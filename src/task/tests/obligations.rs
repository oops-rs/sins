use super::*;

/// One recipient of a multi-recipient request answers: only it is
/// answered; its sibling stays silent, then orphaned once unseated, and
/// a takeover relieves whoever has not answered.
#[test]
fn per_recipient_obligations_on_a_multi_recipient_request() {
    let mut log = Log(Vec::new());
    let root = log.push(
        NewEvent::new(c(), Kind::Request, addr("senator::alice"), "ship it")
            .to(addr("senator::claude"))
            .to(addr("senator::codex"))
            .to(addr("senator::bob")),
    );
    log.push(
        NewEvent::new(c(), Kind::Note, Address::Speaker, "agent")
            .in_thread(root)
            .with_meta(
                meta::TRIAGE,
                TriagePayload {
                    verdict: TriageVerdict::Agent,
                    p_needs_human: 0.0,
                    p_agent: 0.0,
                    p_unsure: 0.0,
                    rule: None,
                    reason: None,
                }
                .value(),
            ),
    );
    log.push(NewEvent::new(c(), Kind::Answer, addr("senator::claude"), "done").in_thread(root));
    let board = log.board();
    let ob = board.obligations(root).unwrap();
    assert!(ob.gated, "an agent request waits for triage");
    assert_eq!(
        ob.recipients
            .iter()
            .map(|r| r.recipient.to_string())
            .collect::<Vec<_>>(),
        ["senator::claude", "senator::codex"],
        "people are not obligated recipients"
    );
    let presence = no_presence();
    let now = Utc::now() + chrono::Duration::minutes(45);
    let inputs = ObligationInputs {
        presence: &presence,
        roster: None,
        now,
    };
    let all = board.recipient_obligations(root, inputs);
    assert_eq!(
        obligation_of(&all, "senator::claude").obligation,
        RecipientObligation::Answered
    );
    let codex = obligation_of(&all, "senator::codex");
    assert_eq!(codex.obligation, RecipientObligation::DeliveredSilent);
    assert!(codex.age_secs >= 44 * 60, "{codex:?}");
    assert_eq!(codex.window, root);
    assert_eq!(codex.accountable_person, Some(name("alice")), "the opener");

    // Codex goes absent: orphaned, aged from when it went away.
    let mut away = no_presence();
    let gone = Utc::now() + chrono::Duration::minutes(40);
    away.insert(path("codex"), (crate::PresenceState::Absent, gone));
    let codex = obligation_of(
        &board.recipient_obligations(
            root,
            ObligationInputs {
                presence: &away,
                ..inputs
            },
        ),
        "senator::codex",
    );
    assert_eq!(codex.obligation, RecipientObligation::AbsentOrOffline);
    assert_eq!(codex.since, gone);

    // Explicitly unseated wins over presence.
    log.push(
        crate::CommitteeSeatChange {
            senator: path("codex"),
            action: crate::CommitteeSeatAction::Unseat,
            by: name("alice"),
        }
        .event(c(), crate::EventId::new()),
    );
    let board = log.board();
    assert!(board.unseated_since(&path("codex")).is_some());
    let all = board.recipient_obligations(
        root,
        ObligationInputs {
            presence: &away,
            ..inputs
        },
    );
    assert_eq!(
        obligation_of(&all, "senator::codex").obligation,
        RecipientObligation::Unseated
    );
    assert_eq!(
        obligation_of(&all, "senator::claude").obligation,
        RecipientObligation::Answered
    );

    // A person takes it over: codex owes nothing any more; claude's answer stands.
    let mut took = StatusPayload::new(StatusState::Suspended);
    took.takeover = Some(name("alice"));
    log.push(status(root, addr("senator::alice"), took));
    let all = log.board().recipient_obligations(root, inputs);
    assert_eq!(
        obligation_of(&all, "senator::codex").obligation,
        RecipientObligation::Relieved
    );
    assert_eq!(
        obligation_of(&all, "senator::claude").obligation,
        RecipientObligation::Answered
    );
}

/// Progress, covers, reassignment, follow-ups and acceptance per
/// recipient.
#[test]
fn recipient_progress_cover_reassign_follow_up_and_acceptance() {
    let mut log = Log(Vec::new());
    let root = log.push(
        NewEvent::new(c(), Kind::Request, addr("senator::alice"), "fix it")
            .to(addr("senator::claude"))
            .to(addr("senator::codex"))
            .with_meta(
                meta::TRIAGE,
                TriagePayload {
                    verdict: TriageVerdict::Agent,
                    p_needs_human: 0.0,
                    p_agent: 0.0,
                    p_unsure: 0.0,
                    rule: None,
                    reason: None,
                }
                .value(),
            ),
    );
    log.push(status(
        root,
        addr("senator::claude"),
        StatusPayload::new(StatusState::Processing),
    ));
    // The Speaker covers for codex.
    log.push(
        NewEvent::new(c(), Kind::Answer, Address::Speaker, "from its checkpoint")
            .in_thread(root)
            .on_behalf_of(addr("senator::codex")),
    );
    let presence = no_presence();
    let inputs = ObligationInputs {
        presence: &presence,
        roster: None,
        now: Utc::now(),
    };
    let board = log.board();
    assert!(
        !board.obligations(root).unwrap().gated,
        "carried its verdict"
    );
    let all = board.recipient_obligations(root, inputs);
    assert_eq!(
        obligation_of(&all, "senator::claude").obligation,
        RecipientObligation::Active
    );
    assert_eq!(
        obligation_of(&all, "senator::codex").obligation,
        RecipientObligation::Answered
    );
    assert!(
        board
            .obligations(root)
            .unwrap()
            .recipient(&addr("senator::codex"))
            .unwrap()
            .covered
    );

    // A follow-up request naming codex opens a new window for it only.
    let follow = log.push(
        NewEvent::new(c(), Kind::Request, addr("senator::alice"), "and the tests")
            .in_thread(root)
            .to(addr("senator::codex")),
    );
    let all = log.board().recipient_obligations(root, inputs);
    let codex = obligation_of(&all, "senator::codex");
    assert_eq!(codex.obligation, RecipientObligation::DeliveredSilent);
    assert_eq!(codex.window, follow);
    assert_eq!(
        obligation_of(&all, "senator::claude").obligation,
        RecipientObligation::Active
    );

    // Reassigned to gemini: claude and codex are relieved, gemini owes it.
    let mut assign = StatusPayload::new(StatusState::Processing);
    assign.next_owner = Some(addr("senator::gemini"));
    log.push(
        status(root, Address::Committee, assign)
            .with_meta(meta::THREAD_ASSIGNEE, serde_json::json!("senator::gemini")),
    );
    let all = log.board().recipient_obligations(root, inputs);
    assert_eq!(
        obligation_of(&all, "senator::claude").obligation,
        RecipientObligation::Relieved
    );
    assert_eq!(
        obligation_of(&all, "senator::codex").obligation,
        RecipientObligation::Relieved
    );
    assert_eq!(
        obligation_of(&all, "senator::gemini").obligation,
        RecipientObligation::DeliveredSilent
    );

    // Gemini answers awaiting acceptance; a watchdog note does not reopen it.
    log.push(NewEvent::new(c(), Kind::Answer, addr("senator::gemini"), "done").in_thread(root));
    let mut delivered = StatusPayload::new(StatusState::Active);
    delivered.awaiting_acceptance = true;
    let marked = log.push(status(root, addr("senator::gemini"), delivered));
    let payload = WatchdogPayload {
        root,
        recipient: "senator::alice".into(),
        phase: WatchdogPhase::StaleAcceptance,
        age_secs: 90_000,
    };
    let note = log.push(
        NewEvent::new(c(), Kind::Note, Address::Committee, "stale")
            .in_thread(root)
            .with_meta(WATCHDOG_META, payload.value()),
    );
    let board = log.board();
    let thread = board.get(root).unwrap();
    assert!(
        thread.awaiting_acceptance,
        "the watchdog's note never reopens"
    );
    let ob = board.obligations(root).unwrap();
    assert_eq!(ob.acceptance_since.map(|(s, _)| s), Some(marked));
    assert_eq!(ob.watchdog.len(), 1);
    assert_eq!(ob.watchdog[0].seq, note);
    assert!(ob.reported(WatchdogPhase::StaleAcceptance, "senator::alice", marked));
    assert!(!ob.reported(WatchdogPhase::StaleAcceptance, "senator::alice", note));
    let all = board.recipient_obligations(root, inputs);
    assert_eq!(
        obligation_of(&all, "senator::gemini").obligation,
        RecipientObligation::AwaitingAcceptance
    );
    // A forged mark from a senator is not the watchdog's: it is a
    // senator's word, and reopens as any follow-up does.
    log.push(
        NewEvent::new(c(), Kind::Note, addr("senator::claude"), "forged")
            .in_thread(root)
            .with_meta(WATCHDOG_META, payload.value()),
    );
    let board = log.board();
    let ob = board.obligations(root).unwrap();
    assert_eq!(ob.watchdog.len(), 1, "not a mark");
    assert!(board.get(root).unwrap().reopened);
    assert!(ob.acceptance_since.is_none());
}

/// A follow-up that names nobody is for whoever has the thread by then, not for
/// those it was taken from.
#[test]
fn a_follow_up_does_not_ask_those_whose_work_was_reassigned() {
    for answered in [false, true] {
        let mut log = Log(Vec::new());
        let ask = NewEvent::new(c(), Kind::Request, Address::Speaker, "ship it");
        let root = log.push(ask.to(addr("senator::claude")).to(addr("senator::codex")));
        if answered {
            let done = NewEvent::new(c(), Kind::Answer, addr("senator::claude"), "done");
            log.push(done.in_thread(root));
        }
        let mut assign = StatusPayload::new(StatusState::Processing);
        assign.next_owner = Some(addr("senator::gemini"));
        let assign = status(root, Address::Committee, assign);
        let gemini = serde_json::json!("senator::gemini");
        log.push(assign.with_meta(meta::THREAD_ASSIGNEE, gemini));
        let more = NewEvent::new(c(), Kind::Question, addr("senator::alice"), "how far?");
        let more = log.push(more.in_thread(root));
        let presence = no_presence();
        let inputs = ObligationInputs {
            presence: &presence,
            roster: None,
            now: Utc::now(),
        };
        let all = log.board().recipient_obligations(root, inputs);
        let of = |who: &str| obligation_of(&all, who);
        let gemini = of("senator::gemini");
        assert_eq!(gemini.obligation, RecipientObligation::DeliveredSilent);
        assert_eq!(gemini.window, more);
        let left = [RecipientObligation::Relieved, RecipientObligation::Answered];
        assert_eq!(
            of("senator::claude").obligation,
            left[usize::from(answered)]
        );
        assert_eq!(
            of("senator::codex").obligation,
            RecipientObligation::Relieved
        );
    }
}

#[test]
fn a_solicited_bot_call_is_a_task_root_and_a_plain_speaker_note_to_a_guest_is_not() {
    let mut log = Log(Vec::new());
    let call = log.push(
        NewEvent::new(c(), Kind::Question, Address::Speaker, "summarize the PR")
            .to(addr("guest::lark/ou_bot"))
            .with_meta(BOT_CALL_ID_META, serde_json::json!("call-1")),
    );
    let unsolicited = log.push(
        NewEvent::new(c(), Kind::Question, Address::Speaker, "hello")
            .to(addr("guest::lark/ou_bot")),
    );
    let forged = log.push(
        NewEvent::new(c(), Kind::Question, addr("senator::mallory"), "x")
            .to(addr("guest::lark/ou_bot"))
            .with_meta(BOT_CALL_ID_META, serde_json::json!("call-2")),
    );
    let board = log.board();
    assert!(board.get(call).is_some(), "the bot call is a task");
    assert!(board.get(unsolicited).is_none());
    assert!(board.get(forged).is_none());
    let ob = board.obligations(call).unwrap();
    assert!(ob.bot_call);
    assert!(!ob.gated, "the Speaker's own call is not triaged");
    let presence = no_presence();
    let all = board.recipient_obligations(
        call,
        ObligationInputs {
            presence: &presence,
            roster: None,
            now: Utc::now(),
        },
    );
    assert_eq!(
        obligation_of(&all, "guest::lark/ou_bot").obligation,
        RecipientObligation::DeliveredSilent
    );
    log.push(
        NewEvent::new(c(), Kind::Answer, addr("guest::lark/ou_bot"), "summary").in_thread(call),
    );
    let all = log.board().recipient_obligations(
        call,
        ObligationInputs {
            presence: &presence,
            roster: None,
            now: Utc::now(),
        },
    );
    assert_eq!(
        obligation_of(&all, "guest::lark/ou_bot").obligation,
        RecipientObligation::Answered
    );
}
