//! Who ends what a thread waits for, and who passes it on.

use sins::{
    Redirected,
    api::{PendingQuery, RegisterChild, SetCommitteeVisibility, ThreadOperation},
    engine::{
        host::ops::roles::put_child,
        procedure::{ReadPending, SetVisibility},
    },
};

use super::*;

/// A chair's work for an agent, or the Speaker's for a chair.
async fn gives(w: &World, from: &str, to: &str) -> Reply<Event> {
    let work = event("ios", Kind::Request, from, "build it").to(senator(to));
    w.send(work).await
}

/// A status that asks `who`, a person, to decide.
fn names(who: &str) -> StatusPayload {
    let mut status = StatusPayload::new(StatusState::Suspended);
    status.escalated_to = Some(name(who));
    status.reason = Some("A or B?".into());
    status
}

fn operates(who: &str, operation: &ThreadOperation) -> NewEvent {
    let event = event("ios", Kind::Status, who, "");
    event.with_meta(ThreadOperation::META_KEY, json!(operation))
}

fn decision(owner: Address) -> Option<WaitsOn> {
    Some(WaitsOn::Decision { owner })
}

impl World {
    /// The chair gives the worker something to do, and the worker asks it back. The
    /// question went on to each of `went_to`.
    async fn asked_up_to(&self, went_to: &[&str]) -> Reply<Event> {
        let root = gives(self, "lead", "worker").await?;
        let asks = status("ios", "worker", root.seq, &waits_for("chair"));
        self.send(asks).await?;
        for to in went_to {
            let (from, asks) = match *to {
                "speaker" => ("lead", waits_for("speaker")),
                to => ("claude", names(to)),
            };
            self.send(status("ios", from, root.seq, &asks)).await?;
        }
        Ok(root)
    }

    /// Whether the list has the thread at `root` for `on`.
    async fn lists(&self, root: &Event, on: &Address) -> Reply<bool> {
        let list = ReadPending(root.committee.clone(), PendingQuery::default());
        let items = self.call("alice", list).await?.items;
        Ok((items.iter()).any(|item| item.root == root.seq && item.on == *on))
    }
}

/// The chair gave out the work itself, and so did the Speaker. Each still passes
/// on what it cannot decide, whomever it names, and the person hears what was asked.
#[tokio::test]
async fn a_question_goes_up_in_the_thread_of_whoever_gave_the_work() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", Some("lead")).await?;
        for passes_on in [waits_for("speaker"), names("alice")] {
            let root = gives(&w, "lead", "worker").await?;
            let refused = w.send(status("ios", "lead", root.seq, &passes_on)).await;
            assert_eq!(refused.unwrap_err().status(), 403, "nothing waits for it");
            w.send(status("ios", "worker", root.seq, &names("alice")))
                .await?;
            assert_eq!(w.waits(&root).await?, decision(Address::Chair));

            let mut passes_on = passes_on.clone();
            passes_on.reason = None;
            let passed = w.send(status("ios", "lead", root.seq, &passes_on)).await?;
            assert_eq!(passed.to, [Address::Speaker]);
            let waiting = w.task(&root).await?.waiting.expect("a question");
            assert_eq!(waiting.on, Address::Speaker);
            assert_eq!(waiting.by, senator("worker"));
            assert_eq!(waiting.reason.as_deref(), Some("A or B?"));

            // The Speaker asks the person under its own name.
            let mut asks = names("alice");
            asks.reason = None;
            w.send(status("ios", "claude", root.seq, &asks)).await?;
            let task = w.task(&root).await?;
            assert_eq!(
                (task.waits(), &task.waiting),
                (Some(WaitsOn::Person), &None)
            );
            let asked = task.escalation.expect("a question");
            assert_eq!((asked.to, asked.by), (name("alice"), senator("claude")));
            assert_eq!(asked.reason.as_deref(), Some("A or B?"));
            assert!(w.lists(&root, &senator("alice")).await?);
            assert!(!w.lists(&root, &Address::Speaker).await?);

            let said = event("ios", Kind::Answer, "alice", "B").in_thread(root.seq);
            w.send(said.to(senator("worker"))).await?;
            let task = w.task(&root).await?;
            assert_eq!(task.waits(), Some(WaitsOn::Agents));
            assert!(!task.answered, "it answers the question, not the task");
        }

        let root = gives(&w, "claude", "lead").await?;
        w.send(status("ios", "lead", root.seq, &names("alice")))
            .await?;
        assert_eq!(w.waits(&root).await?, decision(Address::Speaker));
        w.send(status("ios", "claude", root.seq, &names("alice")))
            .await?;
        assert_eq!(w.waits(&root).await?, Some(WaitsOn::Person));
        Ok(())
    })
    .await;
}

/// Whoever a thread waits for says there that somebody else has to decide, and
/// nothing else: not in a thread it asked, nor in one of somebody else.
#[tokio::test]
async fn whoever_is_asked_passes_the_question_on_and_says_nothing_else() {
    on_both(async |log| {
        let w = World::seated(log, "claude").await?;
        w.chaired("ios", "lead").await?;
        type Change = (&'static str, fn(&mut StatusPayload), fn(&mut NewEvent));
        let more: [Change; 14] = [
            ("title", |s| s.title = Some("mine".into()), |_| {}),
            ("steps", |s| s.steps = Some(Vec::new()), |_| {}),
            ("links", |s| s.links = Some(Vec::new()), |_| {}),
            (
                "next owner",
                |s| s.next_owner = Some(senator("lead")),
                |_| {},
            ),
            ("acceptance", |s| s.awaiting_acceptance = true, |_| {}),
            ("another state", |s| s.state = StatusState::Active, |_| {}),
            ("a closed one", |s| s.state = StatusState::Archived, |_| {}),
            ("a takeover", |s| s.takeover = Some(name("alice")), |_| {}),
            ("a withdrawal", |s| s.withdraw = true, |_| {}),
            ("the chair", |s| s.waiting_on = Some(Address::Chair), |_| {}),
            ("an agent", |s| s.waiting_on = Some(senator("next")), |_| {}),
            ("a recipient", |_| {}, |e| e.to.push(senator("worker"))),
            (
                "a name",
                |_| {},
                |e| e.on_behalf_of = Some(senator("alice")),
            ),
            (
                "a key",
                |_| {},
                |e| {
                    e.meta.insert(meta::SEEN.into(), json!(1));
                },
            ),
        ];
        for asker in ["alice", "lead"] {
            let root = gives(&w, asker, "worker").await?;
            w.send(status("ios", "worker", root.seq, &waits_for("chair")))
                .await?;
            let asked = w.task(&root).await?;
            for (what, payload, envelope) in &more {
                for passes_on in [waits_for("speaker"), names("alice")] {
                    let mut passes_on = passes_on;
                    payload(&mut passes_on);
                    let mut event = status("ios", "lead", root.seq, &passes_on);
                    envelope(&mut event);
                    let refused = w.send(event).await.expect_err(what);
                    assert!(
                        [400, 403].contains(&refused.status()),
                        "{what}: {refused:?}"
                    );
                }
            }
            let closed = StatusPayload::new(StatusState::Archived);
            let other = gives(&w, asker, "worker").await?;
            w.send(status("ios", "lead", other.seq, &closed)).await?;
            assert_eq!(w.task(&other).await?.state, StatusState::Archived);
            for from in ["claude", "other"] {
                let passes_on = status("ios", from, root.seq, &waits_for("speaker"));
                assert_eq!(w.send(passes_on).await.unwrap_err().status(), 403);
            }
            assert_eq!(w.task(&root).await?, asked);
            // The bridge's label comes along, but makes nobody the owner.
            let mut passes_on = waits_for("speaker");
            passes_on.session = Some("s-lead".into());
            w.send(status("ios", "lead", root.seq, &passes_on)).await?;
            for from in ["lead", "other"] {
                let asks = w.send(status("ios", from, root.seq, &names("alice")));
                assert_eq!(asks.await.unwrap_err().status(), 403, "{from}");
            }
            let mut asks = names("alice");
            asks.session = Some("s-claude".into());
            w.send(status("ios", "claude", root.seq, &asks)).await?;
            let task = w.task(&root).await?;
            assert_eq!((task.waits(), task.owner), (Some(WaitsOn::Person), None));
        }
        // An agent that was asked by name does the same.
        for on in ["chair", "speaker"] {
            let root = gives(&w, "alice", "worker").await?;
            let asks = waits_for("senator::other");
            w.send(status("ios", "worker", root.seq, &asks)).await?;
            for (from, to) in [("other", "senator::next"), ("next", on)] {
                let next = status("ios", from, root.seq, &waits_for(to));
                assert_eq!(w.send(next).await.unwrap_err().status(), 403, "{from}");
            }
            w.send(status("ios", "other", root.seq, &waits_for(on)))
                .await?;
            assert_eq!(w.waits(&root).await?, decision(on.parse()?));
        }
        Ok(())
    })
    .await;
}

/// It takes back what it asked of a person, and nothing that another asked.
#[tokio::test]
async fn whoever_passed_a_question_on_takes_it_back() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", Some("lead")).await?;
        let root = gives(&w, "lead", "worker").await?;
        let mut back = StatusPayload::new(StatusState::Processing);
        back.withdraw = true;
        let withdraws = async |from: &str| w.send(status("ios", from, root.seq, &back)).await;
        w.send(status("ios", "worker", root.seq, &waits_for("chair")))
            .await?;
        // It is the worker's question until somebody asks a person about it.
        for from in ["lead", "claude"] {
            assert_eq!(withdraws(from).await.unwrap_err().status(), 403, "{from}");
        }
        w.send(status("ios", "lead", root.seq, &waits_for("speaker")))
            .await?;
        w.send(status("ios", "claude", root.seq, &names("alice")))
            .await?;
        assert_eq!(withdraws("lead").await.unwrap_err().status(), 403);
        let on_it = StatusPayload::new(StatusState::Processing);
        let on_it = w.send(status("ios", "claude", root.seq, &on_it)).await;
        assert_eq!(on_it.unwrap_err().status(), 403, "it does not work on it");
        let mut more = back.clone();
        more.title = Some("mine".into());
        let more = w.send(status("ios", "claude", root.seq, &more)).await;
        assert_eq!(more.unwrap_err().status(), 403);
        let mut closed = back.clone();
        closed.state = StatusState::Archived;
        let closed = w.send(status("ios", "claude", root.seq, &closed)).await;
        assert_eq!(closed.unwrap_err().status(), 403);
        assert_eq!(w.waits(&root).await?, Some(WaitsOn::Person));
        // The worker still needs an answer.
        withdraws("claude").await?;
        assert_eq!(w.task(&root).await?.escalation, None);
        assert_eq!(w.waits(&root).await?, decision(Address::Speaker));
        assert!(w.lists(&root, &Address::Speaker).await?);
        w.send(status("ios", "claude", root.seq, &names("alice")))
            .await?;
        withdraws("worker").await?;
        let task = w.task(&root).await?;
        assert_eq!(
            (task.waits(), task.escalation),
            (Some(WaitsOn::Agents), None)
        );
        Ok(())
    })
    .await;
}

/// Whoever no longer has a thread says nothing more in it, not even that what it
/// asked for itself is over.
#[tokio::test]
async fn whoever_lost_a_thread_takes_nothing_back() {
    on_both(async |log| {
        let w = World::seated(log, "claude").await?;
        let ask = event("ios", Kind::Question, "alice", "how far?");
        let root = w.send(ask.to(senator("other"))).await?;
        let assign = |to: &str| {
            let to = senator(to).to_string().parse().unwrap();
            let assign = ThreadOperation::Assign { to };
            assign.append_command(at("ios"), senator("alice"), root.seq, EventId::new())
        };
        w.send(assign("worker")).await?;
        w.send(status("ios", "worker", root.seq, &names("alice")))
            .await?;
        w.send(assign("next")).await?;
        let mut done = StatusPayload::new(StatusState::Active);
        done.awaiting_acceptance = true;
        w.send(status("ios", "next", root.seq, &done)).await?;
        let before = w.task(&root).await?;
        assert!(before.escalation.is_some() && before.awaiting_acceptance);
        for state in [StatusState::Processing, StatusState::Active] {
            let mut back = StatusPayload::new(state);
            back.withdraw = true;
            let refused = w.send(status("ios", "worker", root.seq, &back)).await;
            assert_eq!(refused.unwrap_err().status(), 403);
        }
        assert_eq!(w.task(&root).await?, before);
        Ok(())
    })
    .await;
}

/// The Speaker answers as itself. So does the person who runs it, who may step in
/// at any time. That is no answer to the work, and it stays theirs when another
/// presides later.
#[tokio::test]
async fn the_speaker_answers_for_its_office_under_its_own_name() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let mut settled = Vec::new();
        for (from, on) in [
            ("claude", "speaker"),
            ("claude", "chair"),
            ("alice", "speaker"),
            ("alice", "chair"),
        ] {
            let root = gives(&w, "claude", "lead").await?;
            let asks = if on == "chair" { "worker" } else { "lead" };
            let root = match asks {
                "worker" => gives(&w, "lead", "worker").await?,
                _ => root,
            };
            w.send(status("ios", asks, root.seq, &waits_for(on)))
                .await?;
            let on: Address = on.parse()?;
            assert_eq!(w.waits(&root).await?, decision(on.clone()));
            assert!(w.lists(&root, &on).await?);
            // Her person says something, others give advice.
            for (who, kind) in [
                ("alice", Kind::Note),
                ("alice", Kind::Question),
                ("bob", Kind::Answer),
                ("other", Kind::Answer),
            ] {
                let said = event("ios", kind, who, "A, I would say").in_thread(root.seq);
                w.send(said.to(senator(asks))).await?;
                assert_eq!(w.waits(&root).await?, decision(on.clone()), "{who}");
            }
            let said = event("ios", Kind::Answer, from, "B").in_thread(root.seq);
            let said = said.to(senator(asks));
            let stored = w.send(said.clone()).await?;
            assert_eq!(stored.from, senator(from), "it stays who wrote it");
            let task = w.task(&root).await?;
            assert_eq!(task.waits(), Some(WaitsOn::Agents), "{from} to {on}");
            assert!(!w.lists(&root, &on).await?);
            settled.push((said, stored, root, task));
        }
        // A repeat is the same, and so is what the log says, whoever presides then.
        let w = w.restart("other").await?;
        for (said, stored, root, task) in settled {
            let key = format!("append-receipt:ios:{}", stored.id);
            log.put_registry(&key, None).await?;
            assert_eq!(w.send(said).await?, stored);
            assert_eq!(w.task(&root).await?, task);
        }
        Ok(())
    })
    .await;
}

/// What ends a question goes to whoever asked it, whomever else its author names.
#[tokio::test]
async fn whoever_asked_hears_the_answer() {
    on_both(async |log| {
        let mut w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let by_office = || office("ios", Kind::Note, "B");
        let by = |who: &str, kind: Kind| event("ios", kind, who, "B");
        let goes_on = StatusPayload::new(StatusState::Processing);
        let goes_on = || status("ios", "alice", Seq::ZERO, &goes_on);
        for chain in [true, false] {
            w.admin.set_command_chain(chain).await?;
            // Up to whom the worker's question went, who says what to whom, and who
            // else is told.
            let alice = ["speaker", "alice"];
            let up = |to: &[&'static str]| to.to_vec();
            for (went_to, said, told) in [
                (up(&[]), by("lead", Kind::Answer), vec!["worker"]),
                (
                    up(&[]),
                    by("lead", Kind::Note).to(senator("other")),
                    vec!["worker"],
                ),
                (up(&[]), by("lead", Kind::Question), vec!["worker"]),
                (
                    up(&[]),
                    by("lead", Kind::Note).to(senator("worker")),
                    vec![],
                ),
                (up(&[]), by("other", Kind::Answer), vec![]),
                // It puts somebody else to work, and the question still waits.
                (
                    up(&[]),
                    by("lead", Kind::Request).to(senator("other")),
                    vec![],
                ),
                (
                    up(&[]),
                    by("lead", Kind::Request).to(senator("worker")),
                    vec![],
                ),
                (
                    up(&["speaker"]),
                    by("claude", Kind::Answer).to(senator("lead")),
                    vec!["worker"],
                ),
                (
                    up(&["speaker"]),
                    by("alice", Kind::Answer).to(senator("lead")),
                    vec!["worker"],
                ),
                (up(&["speaker"]), by_office(), vec!["worker"]),
                (up(&["speaker"]), by("lead", Kind::Note), vec![]),
                (
                    up(&alice),
                    by("alice", Kind::Answer).to(senator("lead")),
                    vec!["worker", "claude"],
                ),
                (
                    up(&alice),
                    by("alice", Kind::Decision),
                    vec!["worker", "claude"],
                ),
                (up(&alice), goes_on(), vec!["worker", "claude"]),
                (
                    up(&alice),
                    by("alice", Kind::Request).to(senator("other")),
                    vec![],
                ),
                (
                    up(&alice),
                    by("alice", Kind::Request).to(senator("worker")),
                    vec![],
                ),
                (up(&alice), by("claude", Kind::Note), vec![]),
            ] {
                let root = w.asked_up_to(&went_to).await?;
                let said = said.with_id(EventId::new()).in_thread(root.seq);
                let stored = w.send(said.clone()).await?;
                let told = told.into_iter().map(senator);
                let expected: Vec<_> = said.to.iter().cloned().chain(told).collect();
                assert_eq!(stored.to, expected, "{chain} {went_to:?} {said:?}");
                // Whoever asked hears of it, or somebody still has to decide.
                let hears = stored.to.contains(&senator("worker"));
                let over = w.waits(&root).await?.is_none();
                assert_eq!(over, hears, "{chain} {went_to:?} {said:?}");
                let wrote = Redirected::of(&stored).map(|was| was.to);
                assert_eq!(wrote, (expected != said.to).then(|| said.to.clone()));
                // The server's record of the command is gone.
                let key = format!("append-receipt:ios:{}", stored.id);
                log.put_registry(&key, None).await?;
                assert_eq!(w.send(said).await?, stored);
            }
        }
        // Whoever holds the office by then needs not tell itself.
        let root = gives(&w, "alice", "worker").await?;
        w.send(status("ios", "worker", root.seq, &waits_for("speaker")))
            .await?;
        w = w.restart("worker").await?;
        let said = by("worker", Kind::Note).in_thread(root.seq);
        assert_eq!(w.send(said).await?.to, []);
        assert_eq!(w.waits(&root).await?, None);
        // The chain puts it to somebody else too.
        w = w.restart("claude").await?;
        w.admin.set_command_chain(true).await?;
        let root = gives(&w, "lead", "worker").await?;
        w.send(status("ios", "worker", root.seq, &waits_for("chair")))
            .await?;
        let said = by("lead", Kind::Answer).to(senator("alice"));
        let stored = w.send(said.in_thread(root.seq)).await?;
        assert_eq!(stored.to, [Address::Speaker, senator("worker")]);
        assert_eq!(Redirected::of(&stored).unwrap().to, [senator("alice")]);
        Ok(())
    })
    .await;
}

/// Nobody goes on with what is closed or given to somebody else, and a status that
/// takes a question back or on ends nothing.
#[tokio::test]
async fn whoever_asked_is_told_nothing_when_no_work_goes_on() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", Some("lead")).await?;
        let mut withdraws = StatusPayload::new(StatusState::Processing);
        withdraws.withdraw = true;
        let archives = StatusPayload::new(StatusState::Archived);
        let mut takes_over = StatusPayload::new(StatusState::Suspended);
        takes_over.takeover = Some(name("alice"));
        let assigns = ThreadOperation::Assign {
            to: "ios::senator::other".parse()?,
        };
        let says = |who: &str, said: &StatusPayload| status("ios", who, Seq::ZERO, said);
        let by_office = |said: &StatusPayload| {
            let event = office("ios", Kind::Status, "");
            event.with_meta(meta::STATUS, said.value())
        };
        for chain in [true, false] {
            w.admin.set_command_chain(chain).await?;
            for (said, to) in [
                (says("lead", &archives), vec![]),
                (says("alice", &archives), vec![]),
                (says("alice", &takes_over), vec![]),
                (says("claude", &withdraws), vec![]),
                (says("worker", &withdraws), vec![]),
                (by_office(&names("bob")), vec![]),
                (by_office(&waits_for("senator::other")), vec!["other"]),
                (operates("alice", &assigns), vec!["other"]),
            ] {
                let root = w.asked_up_to(&["speaker", "alice"]).await?;
                let said = said.with_id(EventId::new()).in_thread(root.seq);
                let stored = w.send(said.clone()).await?;
                let to: Vec<_> = to.into_iter().map(senator).collect();
                assert_eq!(stored.to, to, "{chain} {said:?}");
            }
        }
        Ok(())
    })
    .await;
}

/// What the server writes for a command finds itself again, although it went to
/// whoever asked as well.
#[tokio::test]
async fn a_command_that_ends_a_question_can_be_repeated() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        w.admin.set_command_chain(false).await?;
        // A forward leaves a note in the thread.
        let root = gives(&w, "alice", "worker").await?;
        w.send(status("ios", "worker", root.seq, &waits_for("speaker")))
            .await?;
        let forwards = ThreadOperation::Forward {
            to: "web::senator::web-worker".parse()?,
            authorize: false,
            note: None,
        };
        let command = operates("claude", &forwards).in_thread(root.seq);
        let sent = w.send(command.clone()).await?;
        let leaves = |e: &&Event| e.meta.contains_key(meta::FORWARDED_TO);
        let thread = log.thread(&at("ios"), root.seq).await?;
        let left: Vec<_> = thread.iter().filter(leaves).collect();
        assert_eq!(left[0].to, [senator("alice"), senator("worker")]);
        assert_eq!(Redirected::of(left[0]).unwrap().to, [senator("alice")]);
        assert_eq!(w.waits(&root).await?, None);
        assert_eq!(w.send(command).await?, sent);
        assert_eq!(log.thread(&at("ios"), root.seq).await?, thread);

        // A request has one decision, whoever repeats it by whatever command.
        let root = gives(&w, "bobs", "worker").await?;
        w.send(status("ios", "worker", root.seq, &waits_for("speaker")))
            .await?;
        w.send(status("ios", "claude", root.seq, &names("alice")))
            .await?;
        let approves = ThreadOperation::Authorize { refuse: false };
        let approves = || operates("alice", &approves).in_thread(root.seq);
        let made = w.decide("alice", AppendEvent(approves())).await?.event;
        assert_eq!(made.to, [senator("worker"), senator("claude")]);
        assert_eq!(Redirected::of(&made).unwrap().to, [senator("worker")]);
        let again = w.decide("alice", AppendEvent(approves())).await?;
        assert_eq!((again.event, again.duplicate), (made, true));
        Ok(())
    })
    .await;
}

/// The office of a child Senate hears it too, unless the committee has become
/// private since it asked: nothing said there leaves the Senate.
#[tokio::test]
async fn a_child_senate_hears_nothing_from_a_private_committee() {
    on_both(async |log| {
        let w = World::commanded(log, "alice", Some("lead")).await?;
        let speaker = "/senate::senator::bob".parse()?;
        let (ctx, bob) = (w.host.requests.clone(), w.in_person("bob"));
        let body = Ok(RegisterChild { speaker });
        Box::pin(put_child(ctx, bob, Ok("north".into()), body)).await?;
        let north = Address::child(name("north"), at("ios"));
        for private in [false, true] {
            let work = event("ios", Kind::Question, "alice", "how far?");
            let root = w.send(work.to(north.clone())).await?;
            let asks = NewEvent::new(at("ios"), Kind::Status, north.clone(), "");
            let asks = asks.with_meta(meta::STATUS, waits_for("speaker").value());
            w.send(asks.in_thread(root.seq)).await?;
            assert_eq!(w.waits(&root).await?, decision(Address::Speaker));
            if private {
                let hide = SetCommitteeVisibility {
                    private: true,
                    members: None,
                    id: EventId::new(),
                };
                w.call("alice", SetVisibility(at("ios"), hide)).await?;
            }
            let said = event("ios", Kind::Note, "alice", "B").in_thread(root.seq);
            let told = w.send(said).await?.to;
            assert_eq!(told.contains(&north), !private);
            assert_eq!(w.waits(&root).await?, None);
        }
        Ok(())
    })
    .await;
}

/// The same for what was put to the office in a message, and what the office wrote
/// is no longer waited for.
#[tokio::test]
async fn an_item_on_the_docket_ends_with_the_speakers_own_word() {
    on_both(async |log| {
        for speaker in ["claude", "alice"] {
            let log = if speaker == "alice" {
                storage::connect("memory:").await?
            } else {
                log.clone()
            };
            let w = World::commanded(log, speaker, Some("lead")).await?;
            for inside in [false, true] {
                let asks = event("ios", Kind::Question, "lead", "A or B?");
                let asks = if inside {
                    asks.in_thread(gives(&w, "lead", "worker").await?.seq)
                } else {
                    asks
                };
                let asked = w.send(asks.to(Address::Speaker)).await?;
                let root = match asked.thread {
                    Some(root) => w.admin.get(&at("ios"), root).await?.unwrap(),
                    None => asked.clone(),
                };
                assert!(w.lists(&root, &Address::Speaker).await?);
                // What came in by a chat is still to be read.
                let chat = event("ios", Kind::Chat, speaker, "B").in_thread(root.seq);
                w.admin.append(chat).await?;
                assert!(w.lists(&root, &Address::Speaker).await?);
                let said = event("ios", Kind::Note, speaker, "B").in_thread(root.seq);
                w.send(said.to(senator("lead"))).await?;
                assert!(!w.lists(&root, &Address::Speaker).await?, "{speaker}");
            }
        }
        Ok(())
    })
    .await;
}

/// Whoever holds an office may ask for something too, or work on the thread. What it
/// adds to its own question, and how far it is, is no decision.
#[tokio::test]
async fn an_office_does_not_decide_by_going_on_with_its_own_work() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", Some("lead")).await?;
        let adds = |root: &Event| {
            let more = event("ios", Kind::Note, "claude", "and C?").in_thread(root.seq);
            more.to(Address::Chair)
        };
        let root = gives(&w, "alice", "claude").await?;
        w.send(status("ios", "claude", root.seq, &waits_for("chair")))
            .await?;
        let asked = event("ios", Kind::Question, "claude", "A or B?").to(Address::Chair);
        let asked = w.send(asked).await?;
        for root in [&root, &asked] {
            w.send(adds(root)).await?;
            assert!(w.lists(root, &Address::Chair).await?);
            let said = event("ios", Kind::Answer, "lead", "B").in_thread(root.seq);
            w.send(said.to(senator("claude"))).await?;
            assert!(!w.lists(root, &Address::Chair).await?);
        }

        let both = event("ios", Kind::Request, "alice", "build it").to(senator("worker"));
        for (holder, on) in [("lead", Address::Chair), ("claude", Address::Speaker)] {
            let root = w.send(both.clone().with_id(EventId::new()).to(senator(holder)));
            let root = root.await?;
            let asks = waits_for(&on.to_string());
            w.admin.set_command_chain(false).await?;
            w.send(status("ios", "worker", root.seq, &asks)).await?;
            w.admin.set_command_chain(true).await?;
            let on_it = StatusPayload::new(StatusState::Processing);
            w.send(status("ios", holder, root.seq, &on_it)).await?;
            assert_eq!(w.waits(&root).await?, decision(on));
            let said = event("ios", Kind::Note, holder, "B").in_thread(root.seq);
            w.send(said.to(senator("worker"))).await?;
            assert_eq!(w.waits(&root).await?, None);
        }
        Ok(())
    })
    .await;
}

/// Without the chain an office speaks as the office, as before. Only a thread that
/// waits for it goes on with its holder's own word too.
#[tokio::test]
async fn without_the_chain_only_a_thread_that_waits_takes_the_speakers_own_word() {
    on_both(async |log| {
        let w = World::seated(log, "claude").await?;
        w.chaired("ios", "lead").await?;
        let question = event("ios", Kind::Question, "lead", "how?").to(Address::Speaker);
        let question = w.send(question).await?;
        let own = |root: &Event| {
            let said = event("ios", Kind::Answer, "claude", "B").in_thread(root.seq);
            said.to(senator("lead"))
        };
        let said = w.send(own(&question)).await?;
        assert_eq!(said.meta, Default::default());
        assert!(w.is_on_docket(DocketRole::Speaker, &question).await?);

        let root = gives(&w, "alice", "worker").await?;
        let said = w.send(own(&root)).await?;
        assert_eq!(said.meta, Default::default());
        let root = gives(&w, "alice", "worker").await?;
        let mut w = w;
        for on in ["speaker", "chair"] {
            w.send(status("ios", "worker", root.seq, &waits_for(on)))
                .await?;
            // The committee's writer finds that in its log too.
            w = w.restart("claude").await?;
            w.send(own(&root)).await?;
            assert_eq!(w.waits(&root).await?, None, "{on}");
        }
        let said = w.send(own(&root)).await?;
        assert_eq!(said.meta, Default::default(), "nothing waits any more");
        // The chair asks the person whom the worker could have asked.
        w.send(status("ios", "worker", root.seq, &waits_for("chair")))
            .await?;
        w.send(status("ios", "lead", root.seq, &names("alice")))
            .await?;
        assert_eq!(w.waits(&root).await?, Some(WaitsOn::Person));
        Ok(())
    })
    .await;
}

/// Nobody says for themselves that they speak for the office. Between two chairs
/// nobody does.
#[tokio::test]
async fn only_the_server_notes_that_the_speaker_said_it() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        w.chaired("web", "claude").await?;
        let asks = event("web", Kind::Question, "claude", "shall we?");
        let asks = asks.with_meta(meta::INTENDED, json!("ios::chair"));
        let begun = w.send(asks).await?;
        assert!(begun.meta.contains_key(meta::CHAIR_DISCUSSION));
        let more = event("web", Kind::Note, "claude", "today").in_thread(begun.seq);
        w.send(more).await?;
        for committee in ["ios", "web"] {
            let events = log.read(&at(committee), Seq::ZERO, 100).await?;
            assert!((events.iter()).all(|e| !e.meta.contains_key(meta::FOR_OFFICE)));
        }
        let root = gives(&w, "lead", "worker").await?;
        for from in ["worker", "claude", "alice"] {
            let said = event("ios", Kind::Note, from, "B").in_thread(root.seq);
            let said = said.with_meta(meta::FOR_OFFICE, json!("speaker"));
            assert_eq!(w.send(said).await.unwrap_err().status(), 403, "{from}");
        }
        Ok(())
    })
    .await;
}
