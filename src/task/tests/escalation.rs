use super::*;

#[test]
fn an_escalation_survives_the_agent_ticking_off_its_steps() {
    let (log, root) = the_real_sequence();
    let t = log.board().get(root).unwrap().clone();
    assert_eq!(t.state, StatusState::Suspended);
    assert_eq!(t.waits(), Some(WaitsOn::Person));
    assert!(!t.is_settled());
    // The progress update still landed.
    assert_eq!(t.title, "Plan");
    assert!(t.steps[0].done);
    let w = t.waits_on_person(&name("wendell"), Seq(0)).unwrap();
    let e = w.escalation.unwrap();
    assert_eq!(e.reason.as_deref(), Some("nine decisions\nneeded"));
    assert_eq!(e.by, addr("senator::cursor"));
    assert_eq!(t.reason.as_deref(), Some("nine decisions\nneeded"));
    // Seen everything: the escalation still waits, it is not new.
    let w = t.waits_on_person(&name("wendell"), Seq(99)).unwrap();
    assert!(w.escalation.is_some() && w.unread.is_none());
}

#[test]
fn an_escalation_ends_when_the_person_acts() {
    let words = |kind: Kind| {
        let (mut log, root) = the_real_sequence();
        say(&mut log, kind, "senator::wendell", root);
        let t = log.board().get(root).unwrap().clone();
        assert!(t.escalation.is_none());
        assert!(t.waits_on_person(&name("wendell"), Seq(0)).is_none());
        t
    };
    // A reply or a correction hands the thread back to the agent.
    for kind in [Kind::Note, Kind::Question, Kind::Request] {
        assert_eq!(words(kind).waits(), Some(WaitsOn::Agents));
    }
    // Their answer settles it.
    assert_eq!(words(Kind::Answer).waits(), None);
    // Words in a chat group are the Speaker's to read: they answer what
    // was addressed to them, but only the Speaker's status that follows
    // (a hand-off, a takeover) ends the escalation.
    let (mut log, root) = the_real_sequence();
    say(&mut log, Kind::Chat, "senator::wendell", root);
    let t = log.board().get(root).unwrap().clone();
    assert!(t.escalation.is_some() && t.state == StatusState::Suspended);
    assert!(t.directed.is_empty());

    // Taking it over: nothing waits on them as a hand-off any more.
    let (mut log, root) = the_real_sequence();
    let mut take = StatusPayload::new(StatusState::Suspended);
    take.takeover = Some(name("wendell"));
    log.push(status(root, addr("senator::wendell"), take));
    let t = log.board().get(root).unwrap().clone();
    assert!(t.escalation.is_none());
    assert!(t.waits_on_person(&name("wendell"), Seq(0)).is_none());
    assert_eq!(t.takeover, Some(name("wendell")));

    // Somebody else's words do not end it.
    let (mut log, root) = the_real_sequence();
    say(&mut log, Kind::Note, "senator::bob", root);
    assert!(log.board().get(root).unwrap().escalation.is_some());
}

/// The person writes in the thread having seen it up to `seen`.
fn say_seen(log: &mut Log, kind: Kind, root: Seq, seen: Option<u64>) -> Seq {
    let mut e = NewEvent::new(c(), kind, addr("senator::wendell"), "x").in_thread(root);
    if let Some(seen) = seen {
        e = e.with_meta(meta::SEEN, serde_json::json!(seen));
    }
    log.push(e)
}

/// The seq of the escalation in `the_real_sequence`.
fn escalation_seq(log: &Log, root: Seq) -> Seq {
    log.board()
        .get(root)
        .unwrap()
        .escalation
        .as_ref()
        .unwrap()
        .seq
}

#[test]
fn a_reply_that_crossed_the_escalation_does_not_end_it() {
    let (mut log, root) = the_real_sequence();
    let esc = escalation_seq(&log, root);
    // Written before the escalation was shown: seen is one short.
    say_seen(&mut log, Kind::Note, root, Some(esc.0 - 1));
    let t = log.board().get(root).unwrap().clone();
    assert_eq!(t.escalation.as_ref().map(|e| e.seq), Some(esc));
    assert_eq!(t.state, StatusState::Suspended);
    assert_eq!(t.waits(), Some(WaitsOn::Person));
    // Still new for the person, with its reason.
    let w = t.waits_on_person(&name("wendell"), Seq(esc.0 - 1)).unwrap();
    assert!(w.escalation.is_some());
    let unread = w.unread.unwrap();
    assert!(unread.escalated && unread.seq == esc);
    assert_eq!(unread.line, "nine decisions");
    // A message that never saw anything does not end it either.
    say_seen(&mut log, Kind::Question, root, Some(0));
    assert!(log.board().get(root).unwrap().escalation.is_some());
}

#[test]
fn a_reply_after_seeing_the_escalation_ends_it() {
    for kind in [Kind::Note, Kind::Question, Kind::Request, Kind::Answer] {
        let (mut log, root) = the_real_sequence();
        let esc = escalation_seq(&log, root);
        say_seen(&mut log, kind, root, Some(esc.0));
        let t = log.board().get(root).unwrap().clone();
        assert!(t.escalation.is_none());
        assert!(t.waits_on_person(&name("wendell"), Seq(0)).is_none());
    }
    // A `seen` beyond the thread is clamped to the event's own seq: it
    // still covers the escalation.
    let (mut log, root) = the_real_sequence();
    say_seen(&mut log, Kind::Note, root, Some(9_999));
    assert!(log.board().get(root).unwrap().escalation.is_none());
    assert_eq!(
        seen_by_author(log.0.last().unwrap()),
        Some(log.0.last().unwrap().seq)
    );
    // Not a number: no `seen` at all.
    let (mut log, root) = the_real_sequence();
    log.push(
        NewEvent::new(c(), Kind::Note, addr("senator::wendell"), "x")
            .in_thread(root)
            .with_meta(meta::SEEN, serde_json::json!("lots")),
    );
    assert!(log.board().get(root).unwrap().escalation.is_none());
}

#[test]
fn a_reply_without_seen_ends_the_escalation_as_before() {
    let (mut log, root) = the_real_sequence();
    say_seen(&mut log, Kind::Note, root, None);
    assert!(log.board().get(root).unwrap().escalation.is_none());
}

#[test]
fn taking_over_ends_an_escalation_whatever_was_seen() {
    let (mut log, root) = the_real_sequence();
    say_seen(&mut log, Kind::Note, root, Some(0));
    assert!(log.board().get(root).unwrap().escalation.is_some());
    let mut take = StatusPayload::new(StatusState::Suspended);
    take.takeover = Some(name("wendell"));
    log.push(
        status(root, addr("senator::wendell"), take).with_meta(meta::SEEN, serde_json::json!(0)),
    );
    let t = log.board().get(root).unwrap().clone();
    assert!(t.escalation.is_none());
    assert_eq!(t.takeover, Some(name("wendell")));
}

#[test]
fn a_crossed_reply_keeps_what_it_did_not_see_unread() {
    let (mut log, root) = the_real_sequence();
    let esc = escalation_seq(&log, root);
    say_seen(&mut log, Kind::Note, root, Some(esc.0 - 1));
    // The answer before the escalation was seen; the escalation was not.
    let t = log.board().get(root).unwrap().clone();
    assert!(t.directed.iter().all(|d| d.seq > Seq(esc.0 - 1)));
    // An agent's withdrawal still ends it, unchanged.
    let mut back = StatusPayload::new(StatusState::Processing);
    back.withdraw = true;
    from_agent(&mut log, root, back);
    let t = log.board().get(root).unwrap().clone();
    assert!(t.escalation.is_none());
    assert_eq!(t.waits(), Some(WaitsOn::Agents));
}

#[test]
fn only_its_author_withdraws_an_escalation_and_a_progress_update_does_not() {
    let (mut log, root) = the_real_sequence();
    let mut back = StatusPayload::new(StatusState::Processing);
    back.withdraw = true;
    // The Speaker did not make it.
    log.push(status(root, Address::Speaker, back.clone()));
    assert!(log.board().get(root).unwrap().escalation.is_some());
    // A plain update from its author does not withdraw it.
    from_agent(&mut log, root, StatusPayload::new(StatusState::Processing));
    assert!(log.board().get(root).unwrap().escalation.is_some());
    // Its author's explicit withdrawal does.
    from_agent(&mut log, root, back);
    let t = log.board().get(root).unwrap().clone();
    assert!(t.escalation.is_none());
    assert_eq!(t.state, StatusState::Processing);
    assert_eq!(t.waits(), Some(WaitsOn::Agents));
    // The withdrawn escalation is no longer news for the person; the
    // answer to them still is.
    let w = t.waits_on_person(&name("wendell"), Seq(0)).unwrap();
    assert!(w.escalation.is_none());
    assert_eq!(w.unread.unwrap().kind, Kind::Answer);
    // Archiving ends it too.
    let (mut log, root) = the_real_sequence();
    log.push(status(
        root,
        addr("senator::wendell"),
        StatusPayload::new(StatusState::Archived),
    ));
    let t = log.board().get(root).unwrap().clone();
    assert!(t.escalation.is_none());
    assert!(t.waits_on_person(&name("wendell"), Seq(0)).is_none());
}
