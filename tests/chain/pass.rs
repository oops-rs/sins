//! Who ends what a thread waits for, and who passes it on.

use sins::{api::PendingQuery, engine::procedure::ReadPending};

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

fn decision(owner: Address) -> Option<WaitsOn> {
    Some(WaitsOn::Decision { owner })
}

impl World {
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
            assert_eq!(w.waits(&root).await?, None);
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
        withdraws("claude").await?;
        let task = w.task(&root).await?;
        assert_eq!(
            (task.waits(), task.escalation),
            (Some(WaitsOn::Agents), None)
        );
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
