//! What the task threads wait for, as the list of a committee tells it.
use super::*;
use PendingReason::{Acceptance, Answer, Decision, News};

/// For whom, why and since which event, for each thing that waits.
type Row = (String, PendingReason, Seq);

/// Something that happens to a task, by the event it adds to the thread.
type Step = (&'static str, Box<dyn Fn(Seq) -> NewEvent>);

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
fn assigned(root: Seq, who: &str) -> NewEvent {
    let who = format!("senator::{who}");
    let mut assign = StatusPayload::new(StatusState::Processing);
    assign.next_owner = Some(addr(&who));
    let assign = status(root, Address::Committee, assign);
    assign.with_meta(meta::THREAD_ASSIGNEE, serde_json::json!(who))
}

/// `who` says that the thread is in `state`, changed by `with`.
fn says(
    root: Seq,
    who: &str,
    state: StatusState,
    with: impl FnOnce(&mut StatusPayload),
) -> NewEvent {
    let mut says = StatusPayload::new(state);
    with(&mut says);
    status(root, addr(&format!("senator::{who}")), says)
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
    let since = log.push(assigned(root, "gemini"));
    assert_eq!(listed(&log, None), [row("gemini", Answer, since)]);
    // No agent has it now.
    let since = log.push(assigned(root, "bob"));
    assert_eq!(listed(&log, None), [row("bob", Answer, since)]);

    let takes = |state| says(root, "carol", state, |s| s.takeover = Some(name("carol")));
    let taken = log.push(takes(StatusState::Suspended));
    assert_eq!(listed(&log, None), [row("carol", Answer, taken)]);
    let goes_on = log.push(says(root, "carol", StatusState::Processing, |_| {}));
    assert_eq!(listed(&log, None), [row("carol", Answer, goes_on)]);
    let word = NewEvent::new(c(), Kind::Note, addr("senator::carol"), "nearly there");
    let word = log.push(word.in_thread(root).to(addr("senator::alice")));
    let both = [row("carol", Answer, goes_on), row("alice", News, word)];
    assert_eq!(listed(&log, Some(Seq::ZERO)), both);
    // She gives it away.
    let since = log.push(assigned(root, "bob"));
    assert_eq!(listed(&log, None), [row("bob", Answer, since)]);
    log.push(says(root, "carol", StatusState::Archived, |_| {}));
    assert_eq!(listed(&log, Some(Seq::ZERO)), []);
}

/// However a task got there, as long as it waits somebody has it.
#[test]
fn each_task_that_waits_is_there_for_somebody() {
    use StatusState::{Active, Archived, Processing, Suspended};
    let says = |who, state, with: fn(&mut StatusPayload)| {
        move |root| says(root, who, state, with) as NewEvent
    };
    let word = |who: &'static str, kind: Kind| {
        move |root| NewEvent::new(c(), kind.clone(), addr(who), "x").in_thread(root)
    };
    let steps: [Step; 16] = [
        ("answers", Box::new(word("senator::claude", Kind::Answer))),
        (
            "answers too",
            Box::new(word("senator::codex", Kind::Answer)),
        ),
        (
            "the Speaker answers",
            Box::new(word("speaker", Kind::Answer)),
        ),
        (
            "asks again",
            Box::new(word("senator::alice", Kind::Question)),
        ),
        ("works", Box::new(says("claude", Processing, |_| {}))),
        ("goes on", Box::new(says("claude", Active, |_| {}))),
        ("parks", Box::new(says("codex", Suspended, |_| {}))),
        ("waits for the chair", {
            let waits = says("claude", Suspended, |s| s.waiting_on = Some(Address::Chair));
            Box::new(waits)
        }),
        ("escalates", {
            let up = says("codex", Suspended, |s| s.escalated_to = Some(name("alice")));
            Box::new(up)
        }),
        (
            "delivers",
            Box::new(says("claude", Active, |s| s.awaiting_acceptance = true)),
        ),
        ("takes it over", {
            let takes = says("carol", Suspended, |s| s.takeover = Some(name("carol")));
            Box::new(takes)
        }),
        ("takes it on", {
            let takes = says("carol", Processing, |s| s.takeover = Some(name("carol")));
            Box::new(takes)
        }),
        (
            "a person works",
            Box::new(says("carol", Processing, |_| {})),
        ),
        (
            "goes to an agent",
            Box::new(|root| assigned(root, "gemini")),
        ),
        ("goes to a person", Box::new(|root| assigned(root, "bob"))),
        ("ends", Box::new(says("alice", Archived, |_| {}))),
    ];
    for one in &steps {
        for two in &steps {
            for three in &steps {
                let mut log = Log(Vec::new());
                let root = request(&mut log, &["claude", "codex"]);
                for (_, step) in [one, two, three] {
                    log.push(step(root));
                }
                let (waits, listed) = (waits(&log, root), listed(&log, None));
                let story = [one.0, two.0, three.0];
                assert_eq!(waits.is_some(), !listed.is_empty(), "{story:?}: {waits:?}");
                let twice = listed.iter().enumerate();
                let twice = twice.filter(|(at, row)| listed[..*at].contains(row));
                assert_eq!(twice.count(), 0, "{story:?}: {listed:?}");
            }
        }
    }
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
    // Whoever parked it says so, and not whoever asked for the work.
    assert_eq!(only.from, addr("senator::cursor"));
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
