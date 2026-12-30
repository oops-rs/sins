//! Requests that the command chain put to the chair: whose they are until a
//! chair deals with them.
use super::*;
use crate::{AppointmentBasis, ChairFold, ChairPayload, EventId, HandoffBasis};

/// `who` chairs from now on, by appointment or without one.
fn chaired_by(log: &mut Log, who: &str, appointed: bool) -> EventId {
    let mut chair = ChairPayload::new(path(who));
    chair.basis = appointed.then(|| AppointmentBasis::Speaker {
        speaker: path("wendell"),
        session: false,
        unverified: false,
    });
    let set = NewEvent::new(c(), Kind::Note, Address::Committee, "");
    let seq = log.push(set.with_meta(meta::CHAIR, chair.value()));
    log.0[seq.0 as usize - 1].id.clone()
}

/// `worker` asked for something while `lead` was appointed.
fn offered() -> (Log, Seq) {
    let mut log = Log(Vec::new());
    let term = chaired_by(&mut log, "lead", true);
    let ask = NewEvent::new(c(), Kind::Request, addr("senator::worker"), "do it");
    let mark = crate::Handoff::new(HandoffBasis::Chain, term).value();
    let ask = ask.to(addr("senator::lead")).with_meta(meta::HANDOFF, mark);
    let root = log.push(ask);
    (log, root)
}

fn accepted_by(log: &mut Log, root: Seq, chair: &str) -> Seq {
    let working = StatusPayload::new(StatusState::Processing);
    let taken = status(root, addr(&format!("senator::{chair}")), working);
    log.push(taken.with_meta(meta::HANDOFF_ACCEPTED, serde_json::json!("term")))
}

/// Whose the thread is. A board of this thread alone says the same.
fn whose(log: &Log, root: Seq) -> Vec<String> {
    let mut alone = TaskBoard::new(people()).chaired_by(ChairFold::of(&log.0));
    for event in &log.0 {
        if event.seq == root || event.thread == Some(root) {
            alone.observe(event);
        }
    }
    let whole = log.board();
    let agents = |board: &TaskBoard| -> Vec<_> {
        let thread = board.get(root).expect("a task");
        thread.agents().map(ToString::to_string).collect()
    };
    assert_eq!(agents(&whole), agents(&alone));
    agents(&whole)
}

/// Who owes something on it, and since which event.
fn owe(log: &Log, root: Seq) -> Vec<(String, Seq)> {
    let presence = no_presence();
    let inputs = ObligationInputs {
        presence: &presence,
        roster: None,
        now: Utc::now(),
    };
    let all = log.board().recipient_obligations(root, inputs);
    let open = all.into_iter().filter(|r| {
        matches!(
            r.obligation,
            RecipientObligation::DeliveredSilent | RecipientObligation::Active
        )
    });
    open.map(|r| (r.recipient.to_string(), r.window)).collect()
}

fn chair_owes(who: &str, since: u64) -> Vec<(String, Seq)> {
    vec![(format!("senator::{who}"), Seq(since))]
}

/// For whom the thread is on the list of what waits, and why.
fn listed(log: &Log) -> Vec<(String, PendingReason)> {
    let rows = log.board().pending(None).into_iter();
    rows.map(|p| (p.on.to_string(), p.reason)).collect()
}

#[test]
fn until_a_chair_takes_it_on_it_is_for_whoever_is_appointed() {
    let (mut log, root) = offered();
    assert_eq!(whose(&log, root), ["lead"]);
    assert_eq!(owe(&log, root), chair_owes("lead", root.0));

    chaired_by(&mut log, "next", true);
    assert_eq!(whose(&log, root), ["next"]);
    assert_eq!(owe(&log, root), chair_owes("next", 3));

    // One who chairs without an appointment decides nothing, and neither does
    // a person.
    chaired_by(&mut log, "stand-in", false);
    assert_eq!(whose(&log, root), [""; 0]);
    assert_eq!(owe(&log, root), []);
    // The Speaker says who gets it.
    let given = ("speaker".to_owned(), PendingReason::Decision);
    assert_eq!(listed(&log), [given]);
    chaired_by(&mut log, "alice", true);
    assert_eq!(whose(&log, root), [""; 0]);
    assert_eq!(owe(&log, root), []);

    chaired_by(&mut log, "lead", true);
    assert_eq!(whose(&log, root), ["lead"]);
    assert_eq!(owe(&log, root), chair_owes("lead", 6));
    let lead = ("senator::lead".to_owned(), PendingReason::Answer);
    assert_eq!(listed(&log), [lead]);
    accepted_by(&mut log, root, "lead");
    chaired_by(&mut log, "next", true);
    assert_eq!(whose(&log, root), ["lead"]);
    assert_eq!(owe(&log, root), chair_owes("lead", 6));
}

/// What the desk passes on from another committee waits for a person's
/// authorization, unless a chair decides on it.
#[test]
fn what_a_chair_decides_on_waits_for_no_person() {
    use ForwardedRequestState::{Authorized, AwaitingAuthorization, Completed};
    let passed_on = |handed: bool| {
        let mut log = Log(Vec::new());
        let term = chaired_by(&mut log, "lead", true);
        let origin = crate::Origin {
            locator: "/senate::office::senator::worker".parse().unwrap(),
            thread: Seq(228),
        };
        let mut on = NewEvent::new(c(), Kind::Request, Address::Speaker, "do it")
            .to(addr("senator::lead"))
            .with_meta(meta::ORIGIN, origin.value());
        if handed {
            let mark = crate::Handoff::new(HandoffBasis::Chain, term);
            on = on.with_meta(meta::HANDOFF, mark.value());
        }
        let root = log.push(on);
        (log, root)
    };
    let state = |log: &Log, root| {
        let board = log.board();
        let thread = board.get(root).expect("a task");
        // The asker's task, in its own committee, says the same.
        let linked = LinkedTaskSummary::from_thread(c(), thread).forwarded_request_state;
        assert_eq!(linked, thread.forwarded_request_state());
        linked
    };
    let authorized = |log: &Log, root: Seq| {
        let target = &log.0[root.0 as usize - 1];
        let auth = crate::ExecutionAuthPayload {
            authorized_by: name("wendell"),
            mode: crate::ExecutionAuthMode::Direct,
            note: None,
            target_event_id: Some(target.id.clone()),
        };
        NewEvent::new(c(), Kind::Note, Address::Speaker, "authorized")
            .to(addr("senator::lead"))
            .in_thread(root)
            .with_id(crate::ExecutionAuthPayload::grant_id(target))
            .with_meta(meta::EXECUTION_AUTH, auth.value())
    };

    let (log, root) = passed_on(false);
    assert_eq!(state(&log, root), Some(AwaitingAuthorization));

    let (mut log, root) = passed_on(true);
    assert_eq!(state(&log, root), None);
    let mut direct = Log(log.0.clone());
    accepted_by(&mut log, root, "lead");
    assert_eq!(state(&log, root), None);
    let done = NewEvent::new(c(), Kind::Answer, addr("senator::lead"), "done");
    log.push(done.in_thread(root));
    assert_eq!(state(&log, root), Some(Completed));

    // A person can authorize it all the same.
    let grant = authorized(&direct, root);
    direct.push(grant);
    assert_eq!(state(&direct, root), Some(Authorized));
}

#[test]
fn it_stays_with_the_chair_that_dealt_with_it() {
    let archive = |root| {
        let closed = StatusPayload::new(StatusState::Archived);
        status(root, addr("senator::worker"), closed)
    };
    let take_over = |root| {
        let mut taken = StatusPayload::new(StatusState::Suspended);
        taken.takeover = Some(name("wendell"));
        status(root, addr("senator::wendell"), taken)
    };
    let answer = |root| {
        let no = NewEvent::new(c(), Kind::Answer, addr("senator::next"), "no");
        no.in_thread(root)
    };
    for end in [archive, take_over, answer] {
        let (mut log, root) = offered();
        chaired_by(&mut log, "next", true);
        log.push(end(root));
        chaired_by(&mut log, "lead", true);
        assert_eq!(whose(&log, root), ["next"]);
        assert_eq!(owe(&log, root), []);
    }

    let (mut log, root) = offered();
    let assign = status(
        root,
        addr("senator::wendell"),
        StatusPayload::new(StatusState::Processing),
    );
    let other = serde_json::json!("senator::other");
    log.push(assign.with_meta(meta::THREAD_ASSIGNEE, other));
    chaired_by(&mut log, "next", true);
    assert_eq!(whose(&log, root), ["other"]);
}

/// Words of others do not settle it, and once the Speaker has answered no later
/// chair owes an answer.
#[test]
fn an_answer_of_somebody_else_leaves_it_with_the_office() {
    for from in ["senator::other", "senator::worker", "speaker"] {
        let (mut log, root) = offered();
        let answer = NewEvent::new(c(), Kind::Answer, addr(from), "do it so");
        log.push(answer.in_thread(root));
        chaired_by(&mut log, "next", true);
        assert_eq!(whose(&log, root), ["next"], "{from}");
        assert_eq!(owe(&log, root), [], "{from}");
        // Until the one who asked wants more.
        let more = NewEvent::new(c(), Kind::Note, addr("senator::worker"), "and this?");
        let more = if from == "senator::worker" {
            continue;
        } else {
            more.in_thread(root)
        };
        log.push(more);
        chaired_by(&mut log, "lead", true);
        assert_eq!(owe(&log, root), chair_owes("lead", 6), "{from}");
    }

    // A question that names nobody is for whoever chairs by then.
    let (mut log, root) = offered();
    let answer = NewEvent::new(c(), Kind::Answer, addr("speaker"), "do it so");
    log.push(answer.in_thread(root));
    chaired_by(&mut log, "next", true);
    let more = NewEvent::new(c(), Kind::Question, addr("senator::worker"), "and this?");
    let more = log.push(more.in_thread(root));
    assert_eq!(owe(&log, root), chair_owes("next", more.0));
}

/// What a secretary puts to a chair is for that chair, under that appointment.
#[test]
fn any_other_request_stays_with_the_chair_it_names() {
    let mut log = Log(Vec::new());
    let term = chaired_by(&mut log, "lead", true);
    let basis = HandoffBasis::Secretary {
        secretary: path("worker"),
        appointment: EventId::new(),
        sending: None,
    };
    let mark = crate::Handoff::new(basis, term).value();
    let ask = NewEvent::new(c(), Kind::Request, addr("senator::worker"), "do it");
    let ask = ask.to(addr("senator::lead")).with_meta(meta::HANDOFF, mark);
    let root = log.push(ask);
    chaired_by(&mut log, "next", true);
    assert_eq!(whose(&log, root), ["lead"]);
    assert_eq!(owe(&log, root), chair_owes("lead", root.0));
}

/// A reader with a part of the log goes by whom the request names.
#[test]
fn without_the_chairs_of_the_log_it_is_for_whom_it_names() {
    let (log, root) = offered();
    let mut part = TaskBoard::new(people());
    part.observe(&log.0[root.0 as usize - 1]);
    assert!(part.get(root).unwrap().is_for(&path("lead")));
}
