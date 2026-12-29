//! Who may start work, and who decides on a request that nobody above its
//! sender gave.
use sins::{
    ConferenceCreateKey, DelegationPermit, ExecutionAuthMode, ExecutionAuthPayload, Handoff,
    HandoffBasis, HandoffLapse, Origin, Redirected,
    api::{
        HandoffInfo, ProposalAction, RegisterChild, ResolveProposalRequest, RunOrderRequest,
        SetAlias, SetCommitteeVisibility, SetSecretaryScope,
    },
    attention,
    engine::{
        host::ops::{
            conference, orders,
            roles::{put_child, set_secretary_scope},
        },
        procedure::{
            AcceptHandoff, AssignAlias, ReadDelegation, ReadHandoff, ReplaceSecretaries,
            ResolveProposal, SetVisibility,
        },
    },
};

use super::*;

fn ask(from: &str, to: &str) -> NewEvent {
    event("ios", Kind::Request, from, "build it").to(to.parse().unwrap())
}

impl World {
    /// Whether the machine of `person` may start `event` now.
    async fn permit(&self, person: &str, event: &Event) -> Reply<Option<DelegationPermit>> {
        let read = ReadDelegation(event.committee.clone(), event.seq);
        self.call(person, read).await
    }

    async fn handoff(&self, event: &Event) -> Reply<HandoffInfo> {
        let read = ReadHandoff(event.committee.clone(), event.seq);
        Ok(self.call("alice", read).await?.expect("a handed request"))
    }

    async fn accept(&self, event: &Event, chair: &str) -> Reply<Event> {
        let accept = AcceptHandoff {
            committee: event.committee.clone(),
            root: event.seq,
            chair: seat(chair),
        };
        Ok(self.call("alice", accept).await?.event)
    }

    async fn thread(&self, root: &Event) -> Result<Vec<Event>> {
        Ok(self.log.thread(&root.committee, root.seq).await?)
    }

    /// The people the thread at `root` asks something of, by the rules of
    /// their own inboxes.
    async fn asks(&self, root: &Event) -> Result<Vec<&'static str>> {
        let (events, task) = (self.thread(root).await?, self.find_task(root).await?);
        let asked = |who: &&str| {
            let who = name(who);
            events.iter().any(|e| attention(e, &who).is_some())
                || (task.as_ref()).is_some_and(|t| t.waits_on_person(&who, Seq::ZERO).is_some())
        };
        Ok(["alice", "bob"].into_iter().filter(asked).collect())
    }
}

/// What the Speaker gives starts at once, down to the last agent.
#[tokio::test]
async fn work_goes_down_without_asking_a_person() {
    on_both(async |log| {
        let w = World::seated(log.clone(), "claude").await?;
        w.admin.set_appointed_authority(true).await?;
        let term = w.appoint("ios", "lead").await?;
        w.admin.set_command_chain(true).await?;

        let given = w.send(ask("claude", "senator::lead")).await?;
        let signed = w
            .send(office("ios", Kind::Request, "and this").to(Address::Chair))
            .await?;
        for (event, wrote) in [(&given, None), (&signed, Some(vec![Address::Chair]))] {
            assert_eq!(event.to, [senator("lead")]);
            assert_eq!(Redirected::of(event).map(|was| was.to), wrote);
            let stamp = ExecutionAuthPayload::of(event).expect("a stamp");
            assert_eq!(stamp.authorized_by, name("claude"));
            let appointment = Some(term.clone());
            assert_eq!(stamp.mode, ExecutionAuthMode::Speaker { appointment });
            let permit = w.permit("alice", event).await?.expect("a permit");
            assert_eq!(permit.grant_id, term);
            assert!(permit.allows(event, &seat("lead"), &name("alice")));
            assert_eq!(w.permit("bob", event).await?, None);
            assert_eq!(w.thread(event).await?.len(), 1, "nobody judges it");
            assert_eq!(w.asks(event).await?, [""; 0]);
        }
        let below = w.send(ask("lead", "senator::worker")).await?;
        assert!(w.permit("alice", &below).await?.is_some());
        assert_eq!(w.asks(&below).await?, [""; 0]);

        // It ends with the appointment, like the work of the chair.
        w.appoint("ios", "next").await?;
        for event in [&given, &signed, &below] {
            assert_eq!(w.permit("alice", event).await?, None);
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn without_a_chair_the_speaker_gives_work_to_the_agents_of_its_person() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", None).await?;
        let given = w.send(ask("claude", "senator::worker")).await?;
        let mode = ExecutionAuthPayload::of(&given).expect("a stamp").mode;
        assert_eq!(mode, ExecutionAuthMode::Speaker { appointment: None });
        let permit = w.permit("alice", &given).await?.expect("a permit");
        assert_eq!(permit.grant_id, given.id);

        // Nobody else's agents: their person decides, as before.
        let other = w.send(ask("claude", "senator::bobs")).await?;
        assert!(ExecutionAuthPayload::of(&other).is_none());
        assert_eq!(w.asks(&other).await?, ["bob"]);

        // A closed thread is not started again.
        let closed = StatusPayload::new(StatusState::Archived);
        w.send(status("ios", "claude", given.seq, &closed)).await?;
        assert_eq!(w.permit("alice", &given).await?, None);

        // Nor is anything once the chain is off.
        let given = w.send(ask("claude", "senator::worker")).await?;
        assert!(w.permit("alice", &given).await?.is_some());
        w.admin.set_command_chain(false).await?;
        assert_eq!(w.permit("alice", &given).await?, None);
        Ok(())
    })
    .await;
}

/// The Speaker gives itself nothing, nor an agent that has no seat there: its
/// person decides, as before.
#[tokio::test]
async fn the_speaker_starts_neither_itself_nor_an_agent_without_a_seat() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("claude")).await?;
        for to in ["senator::claude", "senator::web-worker"] {
            let root = w.send(ask("claude", to)).await?;
            assert_eq!(root.to, [to.parse()?]);
            assert!(ExecutionAuthPayload::of(&root).is_none(), "{to}");
            assert_eq!(w.permit("alice", &root).await?, None, "{to}");
            assert_eq!(w.asks(&root).await?, ["alice"], "{to}");
        }
        Ok(())
    })
    .await;
}

/// It is the Speaker's work only while that one is Speaker, and only for an
/// agent that still sits there.
#[tokio::test]
async fn work_that_the_speaker_gave_ends_with_the_office_or_the_seat() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", None).await?;
        let mut given = Vec::new();
        for to in ["senator::worker", "senator::other"] {
            given.push(w.send(ask("claude", to)).await?);
        }
        let started = async |w: &World| -> Result<Vec<bool>> {
            let mut started = Vec::new();
            for event in &given {
                started.push(w.permit("alice", event).await?.is_some());
            }
            Ok(started)
        };
        assert_eq!(started(&w).await?, [true, true]);
        w.unseat("ios", "worker").await?;
        assert_eq!(started(&w).await?, [false, true]);
        let w = w.restart("next").await?;
        assert_eq!(started(&w).await?, [false, false]);
        let w = w.restart("claude").await?;
        assert_eq!(started(&w).await?, [false, true]);
        Ok(())
    })
    .await;
}

/// What a person or a standing order already authorized is not decided again,
/// and a request inside a thread is a message there.
#[tokio::test]
async fn what_carries_an_authority_of_its_own_stays_where_it_was_put() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let plain = |root: &Event, to: Address| {
            assert_eq!(root.to, [to]);
            for key in [Redirected::META_KEY, meta::HANDOFF] {
                assert_eq!(root.meta.get(key), None, "{key}");
            }
        };
        // Alice, at the desk of her agent, authorizes what came from `web`.
        let asked = event("web", Kind::Question, "web-worker", "may I?").to(senator("claude"));
        let origin = Origin {
            locator: format!("web::{}", senator("web-worker")).parse()?,
            thread: w.send(asked).await?.seq,
        };
        let direct = ExecutionAuthPayload {
            authorized_by: name("alice"),
            mode: ExecutionAuthMode::Direct,
            note: None,
            target_event_id: None,
        };
        let given = office("ios", Kind::Request, "build it").to(senator("worker"));
        let given = given
            .with_meta(meta::ORIGIN, origin.value())
            .with_meta(meta::DESK_PERSON, json!("alice"))
            .with_meta(meta::EXECUTION_AUTH, direct.value());
        plain(&w.send(given).await?, senator("worker"));

        let order = json!({"v": 1, "title": "t", "resolution": "r",
            "effect": {"kind": "standing_order", "spec": {
                "name": "nightly", "title": "t", "prompt": "look",
                "scope": {"kind": "advisory"}, "schedule": {"cron": "0 0 1 1 *"}}}});
        let order = event("ios", Kind::Note, "lead", "please").with_meta(meta::PROPOSAL, order);
        let order = w.send(order).await?;
        let approve = ResolveProposalRequest {
            action: ProposalAction::Approve,
            expected_revision: order.id.clone(),
        };
        let approve = ResolveProposal(at("ios"), order.seq, approve);
        w.call("alice", approve).await?;
        let alice = w.host.managed[&name("alice")].identify(&w.host.requests);
        let path = ("ios".into(), "nightly".into());
        let now = Ok(RunOrderRequest {
            matters: Vec::new(),
        });
        let run = orders::run(w.host.requests.clone(), alice.unwrap(), None, Ok(path), now);
        let run = log.get(&at("ios"), run.await?.run_seq).await?;
        plain(&run.expect("the run"), Address::Chair);

        let root = w.send(ask("lead", "senator::worker")).await?;
        let more = ask("worker", "chair").in_thread(root.seq);
        plain(&w.send(more).await?, Address::Chair);
        Ok(())
    })
    .await;
}

/// Whoever an agent asks, the appointed chair decides, and no person is told.
#[tokio::test]
async fn what_an_agent_asks_is_for_its_chair_to_take_on() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        for to in [
            "senator::other",
            "senator::alice",
            "senator::bob",
            "senator::bobs",
            "speaker",
            "chair",
        ] {
            let root = w.send(ask("worker", to)).await?;
            assert_eq!(root.to, [senator("lead")], "{to}");
            let was = Redirected::of(&root).expect(to).to;
            assert_eq!(was, [to.parse()?]);
            let handoff = Handoff::of(&root).expect(to);
            assert_eq!(handoff.basis, HandoffBasis::Chain);
            assert_eq!(
                handoff.asked_for,
                to.parse::<Address>()?.as_senator().cloned()
            );
            assert_eq!(w.asks(&root).await?, [""; 0], "{to}");
            assert_eq!(w.permit("alice", &root).await?, None, "{to}: not yet");
            w.accept(&root, "lead").await?;
            let permit = w.permit("alice", &root).await?.expect(to);
            assert!(permit.allows(&root, &seat("lead"), &name("alice")));
            assert_eq!(w.asks(&root).await?, [""; 0], "{to}");
        }
        let root = w.send(ask("worker", "senator::lead")).await?;
        assert_eq!(root.meta.get(Redirected::META_KEY), None);
        assert_eq!(Handoff::of(&root).unwrap().asked_for, None);
        // The same for somebody else's agent, and for a person who asks for
        // the work of an agent that is not its own.
        for from in ["bobs", "bob"] {
            let root = w.send(ask(from, "senator::worker")).await?;
            assert_eq!(root.to, [senator("lead")], "{from}");
            assert_eq!(w.asks(&root).await?, [""; 0], "{from}");
        }
        Ok(())
    })
    .await;
}

/// The chair answers to the Speaker, and only to it.
#[tokio::test]
async fn what_the_chair_cannot_decide_goes_to_the_speakers_desk() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        for to in ["senator::alice", "senator::bobs", "senator::lead", "chair"] {
            let root = w.send(ask("lead", to)).await?;
            assert_eq!(root.to, [Address::Speaker], "{to}");
            assert_eq!(Redirected::of(&root).expect(to).to, [to.parse()?]);
            assert_eq!(w.asks(&root).await?, [""; 0], "{to}");
            let items = w.docket("ios", DocketRole::Speaker).await?;
            let item = items.iter().find(|i| i.event.seq == root.seq).expect(to);
            let meant = item.intended.as_ref().map(|i| i.address().clone());
            let named: Address = to.parse()?;
            assert_eq!(meant, (named != Address::Chair).then_some(named));
        }
        let meant = ask("lead", "speaker").with_meta(meta::INTENDED, json!("ios::senator::bobs"));
        let root = w.send(meant).await?;
        assert_eq!(root.to, [Address::Speaker]);
        let meant = root.meta.get(meta::INTENDED);
        assert_eq!(meant, Some(&json!("/senate::ios::senator::bobs")));
        let own = w.send(ask("lead", "speaker")).await?;
        assert_eq!(
            (own.to, own.meta.get(Redirected::META_KEY)),
            (vec![Address::Speaker], None)
        );
        Ok(())
    })
    .await;
}

/// A request waits for the office, not for one chair. While there is none it is
/// the Speaker's, and once a chair took it on it is that chair's.
#[tokio::test]
async fn a_request_that_nobody_took_on_stays_with_the_office() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let root = w.send(ask("worker", "senator::other")).await?;
        let agents = async |w: &World| -> Result<Vec<SenatorName>> {
            let task = w.task(&root).await?;
            assert_eq!(task, w.task_alone(&root).await?);
            assert_eq!(w.asks(&root).await?, [""; 0]);
            Ok(task.agents().cloned().collect())
        };
        assert_eq!(agents(&w).await?, [seat("lead")]);
        assert!(!w.is_on_docket(DocketRole::Speaker, &root).await?);

        w.admin.set_command_chain(false).await?;
        let lapsed = w.handoff(&root).await?.lapsed;
        assert_eq!(lapsed, Some(HandoffLapse::SwitchedOff));
        assert!(w.accept(&root, "lead").await.is_err());
        w.admin.set_command_chain(true).await?;

        // Whoever sits there now was not appointed.
        w.unseat("ios", "lead").await?;
        assert_eq!(w.handoff(&root).await?.lapsed, Some(HandoffLapse::NoChair));
        for chair in ["lead", "next", "claude"] {
            assert!(w.accept(&root, chair).await.is_err(), "{chair}");
        }
        assert_eq!(agents(&w).await?.len(), 0);
        assert!(w.is_on_docket(DocketRole::Speaker, &root).await?);

        let term = w.appoint("ios", "next").await?;
        let w = w.restart("claude").await?;
        let now = w.handoff(&root).await?;
        assert_eq!((now.chair, now.lapsed), (seat("next"), None));
        assert_eq!(agents(&w).await?, [seat("next")]);
        assert!(!w.is_on_docket(DocketRole::Speaker, &root).await?);
        assert!(w.accept(&root, "lead").await.is_err());
        // It may ask before it takes the work on.
        let asks = waits_for("speaker");
        w.send(status("ios", "next", root.seq, &asks)).await?;
        w.accept(&root, "next").await?;
        let permit = w.permit("alice", &root).await?.expect("a permit");
        assert_eq!(permit.grant_id, term);
        assert!(permit.allows(&root, &seat("next"), &name("alice")));
        let mut done = StatusPayload::new(StatusState::Active);
        done.phase = Some("half way".into());
        w.send(status("ios", "next", root.seq, &done)).await?;
        assert_eq!(w.task(&root).await?.phase, done.phase);

        // From here on it is the work of that chair, under that term.
        w.appoint("ios", "worker").await?;
        assert_eq!(agents(&w).await?, [seat("next")]);
        assert_eq!(w.permit("alice", &root).await?, None);
        let lapsed = w.handoff(&root).await?.lapsed;
        assert_eq!(lapsed, Some(HandoffLapse::ChairReplaced));
        assert!(w.accept(&root, "worker").await.is_err());
        Ok(())
    })
    .await;
}

/// What the Speaker answered while nobody chaired waits for nobody.
#[tokio::test]
async fn the_desk_is_done_with_a_request_it_answered() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let root = w.send(ask("worker", "senator::other")).await?;
        w.unseat("ios", "lead").await?;
        assert!(w.is_on_docket(DocketRole::Speaker, &root).await?);
        let no = office("ios", Kind::Answer, "no").in_thread(root.seq);
        w.send(no).await?;
        assert!(!w.is_on_docket(DocketRole::Speaker, &root).await?);
        Ok(())
    })
    .await;
}

/// What a chair said no to, or closed, does not come up again with the next.
#[tokio::test]
async fn an_answered_or_closed_request_is_not_passed_on() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let answered = w.send(ask("worker", "senator::other")).await?;
        let no = event("ios", Kind::Answer, "lead", "no").in_thread(answered.seq);
        w.send(no).await?;
        assert!(w.task(&answered).await?.answered);
        let closed = w.send(ask("worker", "senator::other")).await?;
        let archived = StatusPayload::new(StatusState::Archived);
        w.send(status("ios", "lead", closed.seq, &archived)).await?;
        w.unseat("ios", "lead").await?;
        for root in [&answered, &closed] {
            assert!(!w.is_on_docket(DocketRole::Speaker, root).await?);
        }
        w.appoint("ios", "next").await?;
        for root in [&answered, &closed] {
            assert!(w.accept(root, "next").await.is_err());
            let task = w.task(root).await?;
            assert_eq!(task.agents().collect::<Vec<_>>(), [&seat("lead")]);
            assert_eq!(task, w.task_alone(root).await?);
        }
        Ok(())
    })
    .await;
}

/// The Speaker names an agent below the chair: the chair decides who does it.
#[tokio::test]
async fn the_speaker_gives_work_for_an_executor_to_the_chair() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        for event in [
            ask("claude", "senator::worker"),
            office("ios", Kind::Request, "do it").to(senator("worker")),
        ] {
            let root = w.send(event).await?;
            assert_eq!(root.to, [senator("lead")]);
            assert!(ExecutionAuthPayload::of(&root).is_none());
            assert_eq!(Handoff::of(&root).unwrap().asked_for, Some(seat("worker")));
            w.accept(&root, "lead").await?;
            assert!(w.permit("alice", &root).await?.is_some());
        }
        // That chair cannot give Bob's agent anything: Bob decides, as before.
        let root = w.send(ask("claude", "senator::bobs")).await?;
        assert_eq!(root.to, [senator("bobs")]);
        assert_eq!(w.asks(&root).await?, ["bob"]);

        // One who is both gives its work itself, whichever name it signs with.
        w.appoint("ios", "claude").await?;
        for event in [
            ask("claude", "senator::worker"),
            office("ios", Kind::Request, "do it").to(senator("worker")),
        ] {
            let root = w.send(event).await?;
            assert_eq!(root.to, [senator("worker")]);
            assert!(w.permit("alice", &root).await?.is_some());
        }
        Ok(())
    })
    .await;
}

/// One who names several leaves it to the chair which of them does what.
#[tokio::test]
async fn a_request_to_several_is_one_for_the_chair() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        for from in ["worker", "claude"] {
            let both = ask(from, "senator::next").to(senator("other"));
            let root = w.send(both).await?;
            assert_eq!(root.to, [senator("lead")], "{from}");
            let was = Redirected::of(&root).expect(from).to;
            assert_eq!(was, ["next", "other"].map(senator));
            assert_eq!(Handoff::of(&root).unwrap().asked_for, None);
            assert_eq!(w.asks(&root).await?, [""; 0], "{from}");
        }
        let both = ask("claude", "chair").to(senator("worker"));
        let root = w.send(both).await?;
        assert_eq!(root.to, [senator("lead")]);
        assert!(Handoff::of(&root).is_some());
        let both = ask("lead", "senator::alice").to(senator("bobs"));
        let root = w.send(both).await?;
        assert_eq!(root.to, [Address::Speaker]);
        assert_eq!(root.meta.get(meta::INTENDED), None);
        Ok(())
    })
    .await;
}

/// What waits for a chair is not lost when nobody chairs any more.
#[tokio::test]
async fn a_question_to_a_chair_that_is_gone_is_for_the_speaker() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let root = w.send(ask("lead", "senator::worker")).await?;
        let asks = status("ios", "worker", root.seq, &waits_for("chair"));
        w.send(asks).await?;
        let desk = async |w: &World| w.is_on_docket(DocketRole::Speaker, &root).await;
        assert!(!desk(&w).await?);
        w.unseat("ios", "lead").await?;
        assert!(desk(&w).await?);
        // Whoever only sits there has not been given the decision.
        w.chaired("ios", "other").await?;
        assert!(desk(&w).await?);
        w.admin.set_command_chain(false).await?;
        assert!(!desk(&w).await?, "as before");
        w.admin.set_command_chain(true).await?;
        w.unseat("ios", "other").await?;
        w.appoint("ios", "next").await?;
        assert!(!desk(&w).await?);
        assert!(w.is_on_docket(DocketRole::Chair, &root).await?);

        w.unseat("ios", "next").await?;
        let word = office("ios", Kind::Answer, "B").in_thread(root.seq);
        w.send(word).await?;
        assert!(!desk(&w).await?);
        assert_eq!(w.task(&root).await?.waiting, None);
        Ok(())
    })
    .await;
}

/// Secretaries stand beside the chair: they hand it work, and ask the Speaker.
#[tokio::test]
async fn a_secretary_asks_past_the_chair() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let change = SetSecretaryScope {
            id: EventId::new(),
            secretary: seat("codex-clerk"),
            committees: vec![at("ios")],
            acted_by: Some(seat("claude")),
            expected: None,
            unverified: false,
        };
        let local = w.host.local.as_ref().unwrap();
        let local = local.identify(&w.host.requests).unwrap();
        Box::pin(set_secretary_scope(&w.host.requests, &local, change)).await?;

        let work = w.send(ask("codex-clerk", "senator::worker")).await?;
        assert_eq!(work.to, [senator("lead")]);
        let basis = Handoff::of(&work).unwrap().basis;
        assert!(matches!(basis, HandoffBasis::Chain), "{basis:?}");
        let direct = w.send(ask("codex-clerk", "senator::lead")).await?;
        let basis = Handoff::of(&direct).unwrap().basis;
        assert!(matches!(basis, HandoffBasis::Secretary { .. }), "{basis:?}");
        let given = w.send(ask("claude", "senator::codex-clerk")).await?;
        assert!(w.permit("alice", &given).await?.is_some());
        let asked = w.send(ask("codex-clerk", "senator::alice")).await?;
        assert_eq!(asked.to, [Address::Speaker]);
        for root in [work, given, asked] {
            assert_eq!(w.asks(&root).await?, [""; 0]);
        }
        Ok(())
    })
    .await;
}

/// Between committees a request goes up to the Speaker on the one side and down
/// from it on the other.
#[tokio::test]
async fn work_for_another_committee_goes_by_the_speaker() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let term = w.appoint("web", "web-lead").await?;
        let across = |from: &str| {
            let ask = event("ios", Kind::Request, from, "build it");
            ask.with_meta(meta::INTENDED, json!("web::chair"))
        };
        let of_worker = w.send(across("worker")).await?;
        assert_eq!(of_worker.to, [senator("lead")]);
        let of_chair = w.send(across("lead")).await?;
        assert_eq!(of_chair.to, [Address::Speaker]);
        for root in [&of_worker, &of_chair] {
            let meant = root.meta.get(meta::INTENDED);
            assert_eq!(meant, Some(&json!("/senate::web::chair")));
            assert_eq!(w.asks(root).await?, [""; 0]);
        }
        let origin = Origin {
            locator: format!("ios::{}", senator("lead")).parse()?,
            thread: of_chair.seq,
        };
        let on = office("web", Kind::Request, "build it").to(Address::Chair);
        let on = w.send(on.with_meta(meta::ORIGIN, origin.value())).await?;
        assert_eq!(on.to, [senator("web-lead")]);
        let permit = w.permit("alice", &on).await?.expect("a permit");
        assert_eq!(permit.grant_id, term);
        assert_eq!(w.asks(&on).await?, [""; 0]);
        Ok(())
    })
    .await;
}

/// What it passes on for somebody else is decided like that one's own request.
#[tokio::test]
async fn what_the_speaker_passes_on_is_not_its_own_word() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let relay = |to: &str| office("ios", Kind::Request, "please").to(senator(to));
        let for_bob = |to: &str| relay(to).on_behalf_of(senator("bob"));
        let verdict = json!({"verdict": "needs_human", "p_needs_human": 1.0, "p_agent": 0.0,
            "p_unsure": 0.0});
        for event in [
            for_bob("lead"),
            for_bob("worker"),
            for_bob("worker").with_meta(meta::TRIAGE, verdict),
        ] {
            let root = w.send(event).await?;
            assert_eq!(root.to, [senator("lead")]);
            let handed = w.handoff(&root).await?.handoff;
            assert_eq!(handed.basis, HandoffBasis::Chain);
            for key in [meta::EXECUTION_AUTH, meta::TRIAGE] {
                assert_eq!(root.meta.get(key), None, "{key}");
            }
            assert_eq!(w.asks(&root).await?, [""; 0]);
        }
        // The chair does not decide on its own request, whoever carries it.
        let root = w.send(relay("other").on_behalf_of(senator("lead"))).await?;
        assert_eq!(
            (&root.to[..], Handoff::of(&root)),
            (&[senator("other")][..], None)
        );
        // Alice said this to her own agent, in a chat.
        let mut chat = relay("worker").on_behalf_of(senator("alice"));
        chat.source = Some(serde_json::from_value(
            json!({"platform": "im", "group_id": "g"}),
        )?);
        let relayed = w.admin.append(chat).await?.event;
        assert_eq!(relayed.to, [senator("worker")]);
        // She sits at the desk of her agent, and did not authorize anything.
        let in_person = relay("lead").with_meta(meta::DESK_PERSON, json!("alice"));
        let root = w.send(in_person).await?;
        assert_eq!(w.handoff(&root).await?.accepted, None);
        assert!(ExecutionAuthPayload::of(&root).is_none());
        // Nobody else decides for the desk.
        w.unseat("ios", "lead").await?;
        let root = w.send(for_bob("worker")).await?;
        assert_eq!(root.to, [senator("worker")]);
        Ok(())
    })
    .await;
}

/// Nobody takes on what it asked for itself.
#[tokio::test]
async fn one_who_asked_and_then_chairs_leaves_it_to_the_speaker() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let root = w.send(ask("worker", "senator::other")).await?;
        w.appoint("ios", "worker").await?;
        let lapsed = w.handoff(&root).await?.lapsed;
        assert_eq!(lapsed, Some(HandoffLapse::Ineligible));
        assert!(w.accept(&root, "worker").await.is_err());
        assert!(w.is_on_docket(DocketRole::Speaker, &root).await?);
        w.appoint("ios", "next").await?;
        assert!(!w.is_on_docket(DocketRole::Speaker, &root).await?);
        w.accept(&root, "next").await?;
        Ok(())
    })
    .await;
}

/// The desk is no place for what the Speaker may not read.
#[tokio::test]
async fn a_committee_the_speaker_cannot_read_keeps_its_requests() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", None).await?;
        let in_vault = |event: NewEvent| NewEvent {
            committee: at("vault"),
            ..event
        };
        let hide = SetCommitteeVisibility {
            private: true,
            members: None,
            id: EventId::new(),
        };
        w.call("bob", SetVisibility(at("vault"), hide)).await?;
        w.join("vault", "bobs").await?;
        let root = w.send(in_vault(ask("bobs", "senator::bob"))).await?;
        assert_eq!((&root.to[..], root.meta.len()), (&[senator("bob")][..], 0));
        Ok(())
    })
    .await;
}

/// A room has no chair, and nobody decides there for somebody else.
#[tokio::test]
async fn a_request_in_a_conference_stays_as_it_is() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let alice = || {
            let alice = &w.host.managed[&name("alice")];
            alice.identify(&w.host.requests).unwrap()
        };
        let ctx = || w.host.requests.clone();
        let seats =
            ["worker", "other"].map(|who| json!({"target": format!("ios::{}", senator(who))}));
        let create = serde_json::from_value(json!({"topic": "plan", "seats": seats,
            "from": senator("worker"), "origin": "ios"}))?;
        let key = ConferenceCreateKey::new("room")?;
        let made = conference::create_by_key(ctx(), alice(), None, key, create);
        let id = Box::pin(made).await?.summary.id.to_string();
        Box::pin(conference::start(ctx(), alice(), Ok(id.clone()))).await?;
        let post = serde_json::from_value(json!({"from": senator("worker"), "kind": "request",
            "body": "build it", "to": [senator("other")]}))?;
        let posted = conference::post_event(ctx(), alice(), Ok(id), Ok(post));
        let root = Box::pin(posted).await?.event;
        assert_eq!(
            (&root.kind, &root.to[..]),
            (&Kind::Request, &[senator("other")][..])
        );
        assert_eq!(root.meta.get(Redirected::META_KEY), None);
        Ok(())
    })
    .await;
}

/// The office of a child Senate has no place in the chain here, and a chair
/// accepts from senators only.
#[tokio::test]
async fn what_a_child_senate_asks_goes_to_the_speakers_desk() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let bob = w.host.managed[&name("bob")].identify(&w.host.requests);
        let speaker = "/senate::senator::bob".parse()?;
        let ctx = w.host.requests.clone();
        let body = Ok(RegisterChild { speaker });
        Box::pin(put_child(ctx, bob.unwrap(), Ok("north".into()), body)).await?;
        let north = Address::child(name("north"), at("ios"));
        let asks = NewEvent::new(at("ios"), Kind::Request, north, "build it");
        for to in ["senator::worker", "chair"] {
            let ask = AppendEvent(asks.clone().with_id(EventId::new()).to(to.parse()?));
            let root = w.call("bob", ask).await?.event;
            assert_eq!(root.to, [Address::Speaker], "{to}");
            assert_eq!(w.asks(&root).await?, [""; 0], "{to}");
        }
        Ok(())
    })
    .await;
}

/// The desk's secretary that a text calls is told beside the one it is put to.
#[tokio::test]
async fn a_called_secretary_changes_nothing_about_who_decides() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let clerk = "codex-clerk";
        w.join("office", clerk).await?;
        let of_the_desk = serde_json::from_value(json!({"secretaries": [clerk]}))?;
        let set = ReplaceSecretaries(seat("claude"), of_the_desk);
        w.call("alice", set).await?;
        let alias = SetAlias {
            alias: seat("secretary"),
            initial: false,
            committee: Some(at("office")),
            acted_by: None,
        };
        w.call("alice", AssignAlias(seat(clerk), alias)).await?;
        let called = |to: &str| {
            let ask = event("ios", Kind::Request, "worker", "@secretary, build it");
            ask.to(to.parse().unwrap())
        };
        let root = w.send(called("senator::other")).await?;
        assert_eq!(root.to, [senator("lead")]);
        assert_eq!(Handoff::of(&root).unwrap().asked_for, Some(seat("other")));
        let called = root.meta.get(meta::SECRETARY_SUMMON);
        assert_eq!(called, Some(&json!(clerk)));
        // It works the desk, so it answers to nobody but the Speaker.
        let root = w.send(ask(clerk, "senator::alice")).await?;
        assert_eq!(root.to, [Address::Speaker]);
        // The notice that tells it does not depend on `to`.
        let notices = log.read(&at("office"), Seq::ZERO, 100).await?;
        assert!(notices.iter().any(|e| e.to == [senator(clerk)]));
        Ok(())
    })
    .await;
}

/// A chair decides for its own person, whoever asks.
#[tokio::test]
async fn a_chair_of_another_person_takes_work_on_for_that_person() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("bobs")).await?;
        for from in ["worker", "claude"] {
            let root = w.send(ask(from, "senator::bobs")).await?;
            assert_eq!(root.to, [senator("bobs")]);
            let accept = AcceptHandoff {
                committee: at("ios"),
                root: root.seq,
                chair: seat("bobs"),
            };
            w.call("bob", accept).await?;
            assert!(w.permit("bob", &root).await?.is_some(), "{from}");
            assert_eq!(w.permit("alice", &root).await?, None, "{from}");
        }
        // It cannot give Alice's agent anything.
        let root = w.send(ask("bobs", "senator::worker")).await?;
        assert_eq!(root.to, [Address::Speaker]);
        Ok(())
    })
    .await;
}

/// It cannot take on what it wrote itself, though its person asks.
#[tokio::test]
async fn a_chair_does_not_decide_on_what_it_wrote_for_somebody() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("bobs")).await?;
        let of_bob = serde_json::from_value(json!({"secretaries": ["bobs"]}))?;
        w.call("bob", ReplaceSecretaries(seat("bob"), of_bob))
            .await?;
        let for_bob = ask("bobs", "senator::worker").on_behalf_of(senator("bob"));
        let root = w.send(for_bob).await?;
        assert_eq!(
            (&root.to[..], Handoff::of(&root)),
            (&[Address::Speaker][..], None)
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_chair_whose_person_may_not_read_the_committee_is_not_asked() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "alice", Some("bobs")).await?;
        let root = w.send(ask("worker", "senator::other")).await?;
        assert_eq!(root.to, [senator("bobs")]);
        let only_alice = SetCommitteeVisibility {
            private: true,
            members: None,
            id: EventId::new(),
        };
        w.call("alice", SetVisibility(at("ios"), only_alice))
            .await?;
        let root = w.send(ask("worker", "senator::other")).await?;
        assert_eq!(
            (&root.to[..], Handoff::of(&root)),
            (&[senator("other")][..], None)
        );
        Ok(())
    })
    .await;
}

/// A chair that nobody appointed decides nothing.
#[tokio::test]
async fn whoever_only_sits_in_the_chair_is_not_asked() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", None).await?;
        w.chaired("ios", "lead").await?;
        for (from, to) in [
            ("worker", "senator::other"),
            ("worker", "chair"),
            ("lead", "senator::worker"),
        ] {
            let root = w.send(ask(from, to)).await?;
            assert_eq!(root.to, [Address::Speaker], "{from} asks {to}");
            assert_eq!(w.asks(&root).await?, [""; 0]);
        }
        let given = w.send(ask("claude", "senator::worker")).await?;
        assert!(w.permit("alice", &given).await?.is_some());
        Ok(())
    })
    .await;
}

/// With appointed chairs but without the chain a person is asked, as before.
#[tokio::test]
async fn without_the_chain_every_such_request_waits_for_a_person() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        w.admin.set_command_chain(false).await?;
        for (from, to) in [("worker", "other"), ("claude", "lead"), ("lead", "claude")] {
            let command = ask(from, &format!("senator::{to}"));
            let root = w.send(command.clone()).await?;
            assert_eq!((&root.to, root.meta.len()), (&command.to, 0));
            assert_eq!(w.asks(&root).await?, ["alice"], "{from} asks {to}");
        }
        Ok(())
    })
    .await;
}

/// A person who is Speaker works as before; only what agents ask goes up one
/// level at a time.
#[tokio::test]
async fn a_person_who_is_speaker_keeps_its_own_ways() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "alice", None).await?;
        let plain = async |event: NewEvent| -> Result<Event> {
            let (to, root) = (event.to.clone(), w.send(event).await?);
            assert_eq!(root.to, to);
            for key in [Redirected::META_KEY, meta::HANDOFF, meta::EXECUTION_AUTH] {
                assert_eq!(root.meta.get(key), None, "{key}");
            }
            Ok(root)
        };
        let desk = |to: &str| {
            let event = NewEvent::new(at("ios"), Kind::Request, Address::Speaker, "do it");
            let event = event.with_meta(meta::ACTED_BY, json!("alice"));
            event.to(to.parse().unwrap())
        };
        // Without a chair the agents answer to the Speaker, a person.
        let own = plain(ask("alice", "senator::worker")).await?;
        assert_eq!(w.asks(&own).await?, [""; 0]);
        for to in ["senator::other", "senator::alice"] {
            assert_eq!(w.asks(&plain(ask("worker", to)).await?).await?, ["alice"]);
        }
        plain(desk("senator::worker")).await?;
        // Nobody but the Speaker asks somebody else.
        let root = w.send(ask("worker", "senator::bobs")).await?;
        assert_eq!(root.to, [Address::Speaker]);

        w.appoint("ios", "lead").await?;
        plain(ask("alice", "senator::worker")).await?;
        plain(ask("alice", "chair")).await?;
        for event in [
            ask("worker", "senator::other"),
            ask("worker", "senator::alice"),
            desk("senator::worker"),
        ] {
            let root = w.send(event).await?;
            assert_eq!(root.to, [senator("lead")]);
            assert_eq!(w.asks(&root).await?, [""; 0]);
        }
        for to in ["senator::alice", "senator::lead"] {
            assert_eq!(w.asks(&plain(ask("lead", to)).await?).await?, ["alice"]);
        }
        Ok(())
    })
    .await;
}

/// A command keeps its first answer, whoever holds the offices by then.
#[tokio::test]
async fn a_repeat_gets_the_first_answer_after_the_offices_changed() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let commands = [
            ask("worker", "senator::other"),
            ask("worker", "chair"),
            ask("lead", "senator::alice"),
            ask("claude", "chair"),
            office("ios", Kind::Request, "do it").to(Address::Chair),
            ask("claude", "senator::worker"),
        ];
        let mut first = Vec::new();
        for command in &commands {
            first.push(w.send(command.clone()).await?);
        }
        let again = async |w: &World| -> Result {
            let head = log.head(&at("ios")).await?;
            for (command, first) in commands.iter().zip(&first) {
                assert_eq!(&w.send(command.clone()).await?, first);
                let mut other = command.clone();
                other.to = vec![senator("codex-clerk")];
                assert_eq!(w.send(other).await.unwrap_err().status(), 409);
            }
            assert_eq!(log.head(&at("ios")).await?, head);
            Ok(())
        };
        again(&w).await?;
        w.appoint("ios", "next").await?;
        again(&w).await?;
        w.admin.set_command_chain(false).await?;
        again(&w).await?;
        // As in a log whose receipts an earlier version did not write.
        for command in &commands {
            let key = format!("append-receipt:ios:{}", command.id);
            assert!(log.registry_value(&key).await?.is_some());
            log.put_registry(&key, None).await?;
        }
        again(&w).await
    })
    .await;
}

/// Only the writer says that somebody above gave the work.
#[tokio::test]
async fn a_caller_can_neither_stamp_work_nor_say_that_it_was_redirected() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let stamp = json!({"by": "claude", "authorized_by": "claude", "mode": {"speaker": {}}});
        for (key, value) in [
            (meta::EXECUTION_AUTH, stamp),
            (meta::REDIRECTED, json!({"to": ["chair"]})),
            (
                meta::HANDOFF,
                json!({"basis": {"kind": "chain"}, "term": "x"}),
            ),
        ] {
            for event in [
                ask("worker", "senator::other"),
                ask("claude", "senator::lead"),
                office("ios", Kind::Request, "do it").to(Address::Chair),
            ] {
                let refused = w.send(event.with_meta(key, value.clone())).await;
                let status = refused.expect_err(key).status();
                assert!(matches!(status, 400 | 403), "{key}: {status}");
            }
        }
        // Nor does it act for the office.
        let signed = office("ios", Kind::Request, "do it").to(Address::Chair);
        let signed = signed.with_meta(meta::ACTED_BY, json!("worker"));
        assert_eq!(w.send(signed).await.unwrap_err().status(), 403);
        Ok(())
    })
    .await;
}
