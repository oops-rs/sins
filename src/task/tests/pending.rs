//! What the task threads wait for, as the list of a committee tells it.
use super::*;
use PendingReason::{Acceptance, Answer, Decision, News};

/// For whom, why and since which event, for each thing that waits.
type Row = (String, PendingReason, Seq);

fn row(on: &str, reason: PendingReason, seq: Seq) -> Row {
    (format!("senator::{on}"), reason, seq)
}

fn listed(log: &Log, news: Option<Seq>) -> Vec<Row> {
    let all = log.board().pending(news).into_iter();
    all.map(|p| (p.on.to_string(), p.reason, p.seq)).collect()
}

fn request(log: &mut Log, to: &[&str]) -> Seq {
    let ask = NewEvent::new(c(), Kind::Request, addr("senator::alice"), "ship it");
    let to = to.iter().map(|to| addr(&format!("senator::{to}")));
    log.push(to.fold(ask, NewEvent::to))
}

/// `who` does the work from now on.
fn assigned(log: &mut Log, root: Seq, who: &str) -> Seq {
    let who = format!("senator::{who}");
    let mut assign = StatusPayload::new(StatusState::Processing);
    assign.next_owner = Some(addr(&who));
    let assign = status(root, Address::Committee, assign);
    log.push(assign.with_meta(meta::THREAD_ASSIGNEE, serde_json::json!(who)))
}

#[test]
fn of_several_agents_those_who_did_not_answer_have_to() {
    let mut log = Log(Vec::new());
    let root = request(&mut log, &["claude", "codex", "bob"]);
    let (claude, codex) = (row("claude", Answer, root), row("codex", Answer, root));
    assert_eq!(listed(&log, None), [claude, codex.clone()]);
    say(&mut log, Kind::Answer, "senator::claude", root);
    assert_eq!(listed(&log, None), []);

    // Whoever asks again asks all of them, unless they name somebody.
    let more = say(&mut log, Kind::Question, "senator::alice", root);
    let again = [row("claude", Answer, more), row("codex", Answer, more)];
    assert_eq!(listed(&log, None), again);
    say(&mut log, Kind::Answer, "senator::claude", root);
    say(&mut log, Kind::Answer, "senator::codex", root);
    let ask = NewEvent::new(c(), Kind::Question, addr("senator::alice"), "and you?");
    let named = log.push(ask.in_thread(root).to(addr("senator::codex")));
    assert_eq!(listed(&log, None), [row("codex", Answer, named)]);
}

#[test]
fn a_thread_that_went_to_somebody_else_waits_for_them() {
    let mut log = Log(Vec::new());
    let root = request(&mut log, &["claude", "codex"]);
    let since = assigned(&mut log, root, "gemini");
    assert_eq!(listed(&log, None), [row("gemini", Answer, since)]);
    // No agent has it now.
    let since = assigned(&mut log, root, "bob");
    assert_eq!(listed(&log, None), [row("bob", Answer, since)]);

    let mut taken = StatusPayload::new(StatusState::Suspended);
    taken.takeover = Some(name("carol"));
    let taken = log.push(status(root, addr("senator::carol"), taken));
    assert_eq!(listed(&log, None), [row("carol", Answer, taken)]);
    let closed = StatusPayload::new(StatusState::Archived);
    log.push(status(root, addr("senator::carol"), closed));
    assert_eq!(listed(&log, Some(Seq::ZERO)), []);
}

/// Whoever parks a thread and names nobody asks the one it is done for.
#[test]
fn a_parked_thread_waits_for_the_one_it_is_done_for() {
    let mut log = Log(Vec::new());
    let root = request_to_own_agent(&mut log);
    let mut parked = StatusPayload::new(StatusState::Suspended);
    parked.reason = Some("no disk left".into());
    let parked = from_agent(&mut log, root, parked);
    let list = log.board().pending(None);
    let [only] = list.as_slice() else {
        panic!("{list:?}");
    };
    assert_eq!(listed(&log, None), [row("wendell", Decision, parked)]);
    assert_eq!(only.text.as_deref(), Some("no disk left"));
    assert_eq!((only.root, only.title.as_str()), (root, "do the thing"));
}

/// A person can have one thing to decide in a thread, and an office another.
#[test]
fn an_escalation_and_a_question_to_an_office_are_two_things() {
    let mut log = Log(Vec::new());
    let root = request_to_own_agent(&mut log);
    let mut asks = StatusPayload::new(StatusState::Suspended);
    asks.waiting_on = Some(Address::Speaker);
    asks.reason = Some("A or B?".into());
    let speaker = log.push(status(root, addr("senator::codex"), asks));
    let speaker = ("speaker".to_owned(), Decision, speaker);
    assert_eq!(listed(&log, None), std::slice::from_ref(&speaker));
    let person = escalate(&mut log, root, "may I?");
    let person = row("wendell", Decision, person);
    let both = [person, speaker];
    assert_eq!(listed(&log, None), both);
    let list = log.board().pending(None);
    let text: Vec<_> = list.iter().map(|p| p.text.as_deref()).collect();
    assert_eq!(text, [Some("may I?"), Some("A or B?")]);
    // It is something to decide, and no news besides.
    assert_eq!(listed(&log, Some(Seq::ZERO)), both);
}

#[test]
fn delivered_work_waits_for_its_owner_since_it_was_delivered() {
    let mut log = Log(Vec::new());
    let root = request(&mut log, &["claude"]);
    let mut done = StatusPayload::new(StatusState::Active);
    done.awaiting_acceptance = true;
    let done = log.push(status(root, addr("senator::claude"), done));
    assert_eq!(listed(&log, None), [row("alice", Acceptance, done)]);
    let list = log.board().pending(None);
    assert_eq!(list[0].from, addr("senator::claude"));
    // A word to them is news besides.
    let word = NewEvent::new(c(), Kind::Note, addr("senator::claude"), "see the log");
    let word = log.push(word.in_thread(root).to(addr("senator::alice")));
    let both = [row("alice", Acceptance, done), row("alice", News, word)];
    assert_eq!(listed(&log, Some(done)), both);
    assert_eq!(listed(&log, Some(word)), both[..1]);
    assert_eq!(listed(&log, None), both[..1]);
}

/// A later version may know more reasons. Whatever they are, somebody waits.
#[test]
fn a_reason_from_a_later_version_is_one_to_act_on() {
    let known = [
        (Decision, "decision"),
        (PendingReason::Handoff, "handoff"),
        (Acceptance, "acceptance"),
        (Answer, "answer"),
        (News, "news"),
    ];
    for (reason, word) in known {
        assert_eq!(serde_json::json!(reason), word);
        let read: PendingReason = serde_json::from_value(word.into()).unwrap();
        assert_eq!(read, reason);
        assert_eq!(read.waits(), reason != News);
    }
    let read: PendingReason = serde_json::from_value("countersign".into()).unwrap();
    assert_eq!(read, PendingReason::Other);
    assert!(read.waits());
}
