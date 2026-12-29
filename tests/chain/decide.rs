//! What a person decides themselves, and how that is told from what a session
//! writes with their token.
use sins::{
    ActionReceipt, ActionReceiptPhase, ExecutionAuthMode, ExecutionAuthPayload, Handoff, Origin,
    ProposalState, Redirected,
    api::{
        OrderStateChange, OrderTokenAdmin, ProposalAction, ProposalDetail, ProposalStateFilter,
        PutAgendaRequest, PutOrderStateRequest, RegisterChild, ResolveProposalRequest,
        ResolveProposalResponse, RunOrderRequest, ThreadOperation, code,
    },
    engine::{
        host::ops::{Person, orders, roles::put_child},
        procedure::{GetProposal, PutAgenda, ResolveProposal},
    },
};

use super::*;

/// A proposal that `worker` does `action`, or whatever `effect` says.
fn proposal(effect: &serde_json::Value) -> serde_json::Value {
    json!({"v": 1, "title": "t", "resolution": "r", "effect": effect})
}
fn action(slug: &str) -> serde_json::Value {
    json!({"kind": "action", "spec": {"seat": "worker", "action": slug}})
}
fn nightly() -> serde_json::Value {
    json!({"kind": "standing_order", "spec": {
        "name": "nightly", "title": "t", "prompt": "look", "scope": {"kind": "advisory"},
        "schedule": {"cron": "0 0 1 1 *"}, "intake": {}}})
}
fn proposes(from: &str, effect: &serde_json::Value) -> NewEvent {
    event("ios", Kind::Note, from, "please").with_meta(meta::PROPOSAL, proposal(effect))
}

/// `person` decides on the request at `root` by an operation of its mailbox.
fn operates(person: &str, root: &Event, operation: &ThreadOperation) -> NewEvent {
    let event = event(root.committee.as_str(), Kind::Status, person, "").in_thread(root.seq);
    event.with_meta(ThreadOperation::META_KEY, json!(operation))
}

impl World {
    async fn proposal(&self, root: &Event) -> Reply<ProposalDetail> {
        self.call("alice", GetProposal(root.committee.clone(), root.seq))
            .await
    }

    async fn resolves(&self, root: &Event, action: ProposalAction) -> Reply<ResolveProposal> {
        let request = ResolveProposalRequest {
            action,
            expected_revision: self.proposal(root).await?.revision,
        };
        Ok(ResolveProposal(root.committee.clone(), root.seq, request))
    }

    /// Alice approves in person.
    async fn approve(&self, root: &Event) -> Reply<ResolveProposalResponse> {
        let approve = self.resolves(root, ProposalAction::Approve).await?;
        self.decide("alice", approve).await
    }

    async fn stored(&self, seq: Seq) -> Result<Event> {
        Ok(self.log.get(&at("ios"), seq).await?.expect("an event"))
    }

    async fn heads(&self) -> Result<[Seq; 2]> {
        Ok([
            self.log.head(&at("ios")).await?,
            self.log.head(&at("web")).await?,
        ])
    }

    /// `decide` is refused and writes nothing while a token alone speaks for the
    /// person, and done when the host says that they decide it in person.
    async fn only_in_person<T>(
        &self,
        what: &str,
        person: &str,
        decide: impl AsyncFn(Person) -> Reply<T>,
    ) -> Result<T> {
        let (heads, token) = (self.heads().await?, &self.host.managed[&name(person)]);
        let refused = decide(token.identify(&self.host.requests)?).await;
        let refused = refused
            .err()
            .unwrap_or_else(|| panic!("{what}: by a token"));
        assert_eq!(
            (refused.status(), refused.code()),
            (403, code::IN_PERSON),
            "{what}"
        );
        assert_eq!(self.heads().await?, heads, "{what}");
        Ok(decide(self.in_person(person)).await?)
    }
}

/// Alice's agents all hold her token. Nothing that one of them sends with it is
/// taken for her decision.
#[tokio::test]
async fn nobody_signs_for_a_person_with_their_token() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", Some("lead")).await?;
        let ctx = &w.host.requests;
        let does = async |who: Person, what: &NewEvent| -> Reply<Event> {
            let append = AppendEvent(what.clone());
            Ok(Box::pin(invoke(ctx, &who, None, append)).await?.event)
        };
        let verified = |event: &Event| {
            assert_eq!(event.in_person(), Some(InPerson::Verified), "{event:?}");
        };

        // At the desk of her Speaker, with and without an authorization.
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
        let said =
            office("ios", Kind::Note, "I say so").with_meta(meta::DESK_PERSON, json!("alice"));
        for (what, act) in [("an authorization", given), ("a word", said)] {
            let send = async |who| does(who, &act).await;
            let stored = w.only_in_person(what, "alice", send).await?;
            verified(&stored);
            // What was decided once is not asked for again.
            assert_eq!(w.send(act).await?, stored);
        }

        // On a request that waits for Bob, whose agent it is for.
        for operation in [
            ThreadOperation::Authorize { refuse: false },
            ThreadOperation::Authorize { refuse: true },
            ThreadOperation::Forward {
                to: "ios::senator::bobs".parse()?,
                authorize: true,
                note: None,
            },
        ] {
            let root = event("ios", Kind::Request, "claude", "build it").to(senator("bobs"));
            let root = w.send(root).await?;
            let decision = operates("bob", &root, &operation);
            let send = async |who| does(who, &decision).await;
            let what = format!("{operation:?}");
            let decided = w.only_in_person(&what, "bob", send).await?;
            verified(&decided);
            assert_eq!(w.call("bob", AppendEvent(decision)).await?.event, decided);
            if matches!(operation, ThreadOperation::Authorize { .. }) {
                let late = AppendEvent(operates("bob", &root, &operation));
                let late = w.call("bob", late).await.unwrap_err();
                assert_eq!(
                    (late.status(), late.code()),
                    (409, code::CONFLICT),
                    "{what}"
                );
            }
        }

        // On a proposal.
        for (what, vote) in [
            ("a rejection", ProposalAction::Reject { reason: None }),
            ("an approval", ProposalAction::Approve),
        ] {
            let root = w.send(proposes("claude", &action("publish"))).await?;
            let send = async |who: Person| {
                let vote = w.resolves(&root, vote.clone()).await?;
                Box::pin(invoke(ctx, &who, None, vote)).await
            };
            let done = w.only_in_person(what, "alice", send).await?;
            verified(&w.stored(done.event_seq).await?);
            assert_eq!(done.proposal.in_person, Some(InPerson::Verified));
            let dispatch = done.dispatch_seq;
            assert_eq!(dispatch.is_some(), what == "an approval");
            if let Some(dispatch) = dispatch {
                verified(&w.stored(dispatch).await?);
            }
        }
        Ok(())
    })
    .await;
}

/// The log keeps how a decision was first known to be the person's, also where
/// it has no receipt for the command.
#[tokio::test]
async fn a_repeat_keeps_the_first_word() {
    on_both(async |log| {
        let w = World::commanded(log.clone(), "claude", Some("lead")).await?;
        let root = event("ios", Kind::Request, "claude", "build it").to(senator("bobs"));
        let root = w.send(root).await?;
        let said =
            office("ios", Kind::Note, "I say so").with_meta(meta::DESK_PERSON, json!("alice"));
        let authorize = operates("bob", &root, &ThreadOperation::Authorize { refuse: false });
        for (who, act) in [("alice", said), ("bob", authorize)] {
            let first = w.decide(who, AppendEvent(act.clone())).await?;
            assert!(!first.duplicate, "{who}");
            for repeated in [act.clone(), act.clone().with_id(EventId::new())] {
                let key = format!("append-receipt:ios:{}", act.id);
                log.put_registry(&key, None).await?;
                let ctx = &w.host.requests;
                let again = w.host.managed[&name(who)].identify(ctx)?;
                let again = again.in_person(InPerson::Unverified);
                let (id, same) = (repeated.id.clone(), repeated.id == act.id);
                let again = Box::pin(invoke(ctx, &again, None, AppendEvent(repeated))).await;
                let again = again.map_err(|error| format!("{who} {same} {id}: {error}"))?;
                // A note by the desk with an ID of its own is another one.
                let another = who == "alice" && again.event.id != first.event.id;
                assert_eq!(again.duplicate, !another, "{who}");
                let word = [InPerson::Verified, InPerson::Unverified][usize::from(another)];
                assert_eq!(again.event.in_person(), Some(word), "{who}");
            }
        }
        Ok(())
    })
    .await;
}

/// The rest of what starts something in a person's name.
#[tokio::test]
async fn standing_rules_and_new_machines_need_the_person_too() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", Some("lead")).await?;
        let ctx = &w.host.requests;
        let root = w.send(proposes("claude", &nightly())).await?;
        w.approve(&root).await?;

        let path = || Ok(("ios".to_owned(), "nightly".to_owned()));
        let change = async |who, change| {
            let change = Ok(PutOrderStateRequest { change });
            Box::pin(orders::put_state(ctx.clone(), who, None, path(), change)).await
        };
        let tokens = async |who, ask: OrderTokenAdmin| {
            Box::pin(orders::tokens(ctx.clone(), who, None, path(), Ok(ask))).await
        };
        let token = || w.host.managed[&name("alice")].identify(ctx).unwrap();

        // Whoever only takes away needs nobody's word.
        change(token(), OrderStateChange::Pause).await?;
        let resume = async |who| change(who, OrderStateChange::Resume).await;
        let resumed = w.only_in_person("resume", "alice", resume).await?;
        let resumed = w.stored(resumed.seq).await?;
        assert_eq!(resumed.in_person(), Some(InPerson::Verified));
        let run = async |who| {
            let now = RunOrderRequest {
                matters: Vec::new(),
            };
            Box::pin(orders::run(ctx.clone(), who, None, path(), Ok(now))).await
        };
        w.only_in_person("run now", "alice", run).await?;
        let issue = async |who| tokens(who, OrderTokenAdmin::Issue { label: None }).await;
        let issued = w.only_in_person("issue", "alice", issue).await?;
        assert!(issued.token.is_some());
        let id = issued.grants[0].id.clone();
        let rotate = async |who| tokens(who, OrderTokenAdmin::Rotate { id: id.clone() }).await;
        let rotated = w.only_in_person("rotate", "alice", rotate).await?;
        let grants = tokens(token(), OrderTokenAdmin::List).await?.grants;
        let id = grants
            .iter()
            .find(|grant| !grant.revoked)
            .expect("one")
            .id
            .clone();
        assert!(rotated.token.is_some());
        tokens(token(), OrderTokenAdmin::Revoke { id }).await?;
        change(token(), OrderStateChange::Revoke).await?;

        let agenda = PutAgendaRequest {
            title: "t".into(),
            state: Default::default(),
            body: String::new(),
        };
        let put = async |who: Person| {
            let agenda = PutAgenda(at("ios"), name("plan"), agenda.clone());
            Box::pin(invoke(ctx, &who, None, agenda)).await
        };
        let agenda = w.only_in_person("an agenda", "alice", put).await?;
        let agenda = w.stored(agenda.seq).await?;
        assert_eq!(agenda.in_person(), Some(InPerson::Verified));

        let join = async |who| {
            let speaker = "/senate::senator::bob".parse().unwrap();
            let body = Ok(RegisterChild { speaker });
            Box::pin(put_child(ctx.clone(), who, Ok("north".into()), body)).await
        };
        w.only_in_person("a child Senate", "bob", join).await?;
        // It says who it is whenever it starts.
        join(w.host.managed[&name("bob")].identify(ctx)?).await?;
        Ok(())
    })
    .await;
}

/// With the chain off a token is enough, as before, and the log tells which it
/// was. A service or a team is nobody in person.
#[tokio::test]
async fn the_log_tells_a_person_from_their_token() {
    on_both(async |log| {
        let w = World::seated(log, "claude").await?;
        for (how, mark) in [("token", None), ("in person", Some(InPerson::Verified))] {
            let root = w.send(proposes("worker", &action("publish"))).await?;
            assert_eq!(root.meta.get(Redirected::META_KEY), None);
            let approve = w.resolves(&root, ProposalAction::Approve).await?;
            let done = match mark {
                Some(_) => w.decide("alice", approve).await?,
                None => w.call("alice", approve).await?,
            };
            assert_eq!(done.proposal.in_person, mark, "{how}");
            for seq in [done.event_seq, done.dispatch_seq.expect(how)] {
                assert_eq!(w.stored(seq).await?.in_person(), mark, "{how}");
            }
        }
        for (who, mark) in [
            ("alice", Some(InPerson::Verified)),
            ("ops", None),
            ("ci", None),
        ] {
            let note = event("ios", Kind::Note, who, "hello");
            let sent = w.decide(who, AppendEvent(note)).await?.event;
            assert_eq!(sent.in_person(), mark, "{who}");
        }
        // Her agent's word is not hers, whoever sent it.
        let note = event("ios", Kind::Note, "worker", "hello");
        let sent = w.decide("alice", AppendEvent(note)).await?.event;
        assert_eq!(sent.in_person(), None);
        // The host answers for whom it names.
        let root = w.send(proposes("worker", &action("publish"))).await?;
        let (vote, alice) = (
            w.resolves(&root, ProposalAction::Approve).await?,
            name("alice"),
        );
        let vote = w.admin.resolve_proposal(&alice, &vote.0, vote.1, vote.2);
        let voted = vote.await?.proposal;
        assert_eq!(voted.in_person, Some(InPerson::Unverified));
        assert_eq!(w.proposal(&root).await?.state, ProposalState::Approved);
        Ok(())
    })
    .await;
}

/// The actions on the host's list count only when a person approves them in
/// person, whether the chain is on or not.
#[tokio::test]
async fn an_action_on_the_list_needs_the_person() {
    on_both(async |log| {
        let w = World::seated(log.clone(), "claude").await?;
        let listed = |names: &[&str]| names.iter().map(|slug| name(slug)).collect();
        let started = |dispatch: &Event| {
            let started = ActionReceiptPhase::Started;
            let receipt = ActionReceipt::for_dispatch(dispatch, started, None, None);
            let note = event("ios", Kind::Note, "worker", "").in_thread(dispatch.seq);
            note.with_meta(meta::ACTION_RECEIPT, receipt.expect("a dispatch").value())
        };
        let by_token = async |slug: &str| -> Result<Reply<ResolveProposalResponse>> {
            let root = w.send(proposes("worker", &action(slug))).await?;
            let approve = w.resolves(&root, ProposalAction::Approve).await?;
            Ok(w.call("alice", approve).await)
        };
        // Approved while nothing was listed.
        let earlier = by_token("publish")
            .await??
            .dispatch_seq
            .expect("a dispatch");
        let earlier = w.stored(earlier).await?;

        let refused = w.admin.set_in_person_actions(listed(&["publish", "发布"]));
        assert!(refused.await.is_err());
        assert!(w.me().await?.in_person_actions.is_empty());
        w.admin.set_in_person_actions(listed(&["publish"])).await?;
        assert_eq!(w.me().await?.in_person_actions, listed(&["publish"]));

        let refused = by_token("publish").await?.unwrap_err();
        assert_eq!((refused.status(), refused.code()), (403, code::IN_PERSON));
        let other = by_token("restart")
            .await??
            .dispatch_seq
            .expect("a dispatch");
        w.send(started(&w.stored(other).await?)).await?;
        let refused = w.send(started(&earlier)).await.unwrap_err();
        assert_eq!(refused.status(), 403, "{refused}");
        // Whatever became of it can still be told.
        let failed = ActionReceipt::for_dispatch(&earlier, ActionReceiptPhase::Failed, None, None);
        let failed = failed.expect("a dispatch").value();
        let note = event("ios", Kind::Note, "worker", "").in_thread(earlier.seq);
        w.send(note.with_meta(meta::ACTION_RECEIPT, failed)).await?;

        let w = w.restart("claude").await?;
        assert_eq!(w.me().await?.in_person_actions, listed(&["publish"]));
        let root = w.send(proposes("worker", &action("publish"))).await?;
        let dispatch = w.approve(&root).await?.dispatch_seq.expect("a dispatch");
        w.send(started(&w.stored(dispatch).await?)).await?;

        w.admin.set_in_person_actions(listed(&[])).await?;
        assert_eq!(log.registry_value("in-person-actions").await?, None);
        w.send(started(&earlier)).await?;
        Ok(())
    })
    .await;
}

/// Whoever is right above puts a proposal to the next by a revision of its own.
/// Only what the Speaker puts forward is for a person.
#[tokio::test]
async fn a_proposal_goes_up_one_level_at_a_time() {
    on_both(async |log| {
        let w = World::commanded(log, "claude", Some("lead")).await?;
        for speaker in [Address::Speaker, senator("claude")] {
            let root = w.send(proposes("worker", &action("publish"))).await?;
            assert_eq!(root.to, [Address::Chair]);
            assert_eq!(Redirected::of(&root), Some(Redirected::default()));
            assert_eq!(Handoff::of(&root), None);
            assert!(w.is_on_docket(DocketRole::Chair, &root).await?);

            let revise = |mut event: NewEvent| {
                event.thread = Some(root.seq);
                event
            };
            let up = w.send(revise(proposes("lead", &action("publish")))).await?;
            assert_eq!(up.to, [Address::Speaker]);
            assert!(!w.is_on_docket(DocketRole::Chair, &root).await?);
            let mut put = revise(proposes("claude", &action("publish")));
            put.from = speaker.clone();
            if speaker == Address::Speaker {
                put = put.with_meta(meta::ACTED_BY, json!("claude"));
            }
            let put = w.send(put).await?;
            assert_eq!(
                (&put.to[..], put.meta.get(Redirected::META_KEY)),
                (&[][..], None)
            );
            assert_eq!(w.proposal(&root).await?.revision, put.id);

            // Both who opened it and who put it to her hear what she decides.
            let done = w.approve(&root).await?;
            let vote = w.stored(done.event_seq).await?;
            assert_eq!(vote.to, [senator("worker"), speaker]);
            let dispatch = w.stored(done.dispatch_seq.expect("a dispatch")).await?;
            assert_eq!(dispatch.to, [senator("worker")]);
        }
        // Whoever is named already is not told twice.
        for to in ["senator::lead", "senator::alice", "chair"] {
            let root = proposes("worker", &action("publish")).to(to.parse()?);
            let root = w.send(root).await?;
            let expected = match to {
                "senator::lead" => senator("lead"),
                _ => Address::Chair,
            };
            assert_eq!(root.to, [expected], "{to}");
        }
        // A person decides on whatever they open themselves.
        let root = w.send(proposes("worker", &action("publish"))).await?;
        w.approve(&root).await?;

        w.admin.set_command_chain(false).await?;
        let root = w.send(proposes("worker", &action("publish"))).await?;
        assert_eq!(root.to, []);
        let mut late = proposes("claude", &action("publish")).in_thread(root.seq);
        assert_eq!(w.send(late.clone()).await.unwrap_err().status(), 403);
        late.from = Address::Speaker;
        let late = late.with_meta(meta::ACTED_BY, json!("claude"));
        assert_eq!(w.send(late).await.unwrap_err().status(), 403);
        let open = w
            .admin
            .proposals(&at("ios"), ProposalStateFilter::Open)
            .await?;
        assert_eq!(open.proposals.len(), 4);
        Ok(())
    })
    .await;
}

/// The dispatch that a crash left out says how it was approved.
#[cfg(feature = "fixture")]
#[tokio::test]
async fn a_recovered_dispatch_keeps_the_persons_word() {
    use sins::ProposalVote;
    on_both(async |log| {
        let w = World::seated(log, "claude").await?;
        for mark in [None, Some(InPerson::Verified)] {
            let root = w.send(proposes("worker", &action("publish"))).await?;
            let vote = ProposalVote::Approved {
                by: name("alice"),
                revision: root.id.clone(),
            };
            let mut voted = event("ios", Kind::Note, "alice", "yes").in_thread(root.seq);
            voted = voted.with_meta(meta::PROPOSAL_VOTE, vote.value());
            if let Some(mark) = mark {
                voted = voted.with_meta(meta::IN_PERSON, json!(mark));
            }
            w.admin.append(voted).await?;
            let swept = w
                .admin
                .sweep_actions(&at("ios"), chrono::Utc::now())
                .await?;
            assert_eq!(swept.dispatched, 1);
            let head = w.log.head(&at("ios")).await?;
            let dispatch = w.stored(head).await?;
            assert!(sins::is_action_dispatch(&dispatch));
            assert_eq!(dispatch.in_person(), mark);
        }
        Ok(())
    })
    .await;
}
