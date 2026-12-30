//! What a thread waits for the chair, the Speaker or an agent to decide.
use super::*;
use crate::ChairPayload;

fn chaired_by(log: &mut Log, who: &str) -> Seq {
    let chair = ChairPayload::new(path(who)).value();
    let set = NewEvent::new(c(), Kind::Note, Address::Committee, "");
    log.push(set.with_meta(meta::CHAIR, chair))
}

fn waits_for(on: &str) -> StatusPayload {
    let mut status = StatusPayload::new(StatusState::Suspended);
    status.waiting_on = Some(addr(on));
    status.reason = Some("A or B?".into());
    status
}

/// `lead` chairs, and `cursor` needs a decision of `on` for its task.
fn undecided(on: &str) -> (Log, Seq) {
    let mut log = Log(Vec::new());
    chaired_by(&mut log, "lead");
    let root = request_to_own_agent(&mut log);
    from_agent(&mut log, root, waits_for(on));
    (log, root)
}

/// What the Speaker, or the person who runs it, says there under its own name.
fn say_for_office(log: &mut Log, kind: Kind, from: &str, root: Seq) -> Seq {
    let said = NewEvent::new(c(), kind, addr(from), "x").in_thread(root);
    log.push(said.with_meta(meta::FOR_OFFICE, serde_json::json!("speaker")))
}

fn task(log: &Log, root: Seq) -> ThreadSummary {
    log.board().get(root).unwrap().clone()
}

fn owner(log: &Log, root: Seq) -> Option<Address> {
    match task(log, root).waits() {
        Some(WaitsOn::Decision { owner }) => Some(owner),
        _ => None,
    }
}

/// Everything that is no word of the one who decides.
#[test]
fn a_wait_lasts_until_whoever_decides_speaks() {
    for on in ["chair", "speaker", "senator::other"] {
        let (mut log, root) = undecided(on);
        let asked = task(&log, root);
        assert_eq!(owner(&log, root), Some(addr(on)));
        assert_eq!(asked.commission_bucket(Seq(99)), CommissionBucket::Blocked);
        assert!(asked.escalation.is_none() && !asked.is_settled());
        assert!(asked.waits_on_person(&name("wendell"), Seq(0)).is_none());

        for from in ["cursor", "lead", "other"] {
            let from = Address::senator(&path(from));
            log.push(status(root, from, StatusPayload::new(StatusState::Active)));
        }
        say(&mut log, Kind::Answer, "senator::cursor", root);
        say(&mut log, Kind::Note, "senator::wendell", root);
        say(&mut log, Kind::Request, "senator::stranger", root);
        say(&mut log, Kind::Chat, "senator::lead", root);
        say(&mut log, Kind::Chat, "senator::other", root);
        let note = || NewEvent::new(c(), Kind::Note, Address::Speaker, "").in_thread(root);
        let verdict = serde_json::json!({"verdict": "agent", "p_needs_human": 0.0,
            "p_agent": 1.0, "p_unsure": 0.0});
        log.push(note().with_meta(meta::TRIAGE, verdict));
        let routed = serde_json::json!({"kind": "delivered", "committee": "web", "seq": 9});
        log.push(note().with_meta(meta::DESK_OUTCOME, routed));
        let mut guess = NewEvent::new(c(), Kind::Answer, Address::Speaker, "maybe A");
        guess.meta.insert(meta::PROVISIONAL.into(), true.into());
        log.push(guess.in_thread(root));
        // Written before the question was shown.
        for from in ["speaker", "senator::lead", "senator::other"] {
            let crossed = NewEvent::new(c(), Kind::Note, addr(from), "x").in_thread(root);
            let seen = asked.waiting.as_ref().unwrap().seq.0 - 1;
            log.push(crossed.with_meta(meta::SEEN, serde_json::json!(seen)));
        }
        let still = task(&log, root);
        assert_eq!(still.waiting, asked.waiting, "{on}");
        assert_eq!(still.state, StatusState::Suspended, "{on}");
        assert_eq!(still.reason.as_deref(), Some("A or B?"));
    }
}

#[test]
fn a_decision_gives_the_thread_back_to_the_agent_that_asked() {
    let deciders = [
        ("chair", "senator::lead"),
        ("chair", "speaker"),
        ("speaker", "speaker"),
        ("senator::other", "senator::other"),
        ("senator::other", "speaker"),
    ];
    for (on, by) in deciders {
        for kind in [Kind::Answer, Kind::Note, Kind::Question, Kind::Request] {
            let (mut log, root) = undecided(on);
            say(&mut log, kind.clone(), by, root);
            let t = task(&log, root);
            assert_eq!(t.waiting, None, "{on} {by} {kind}");
            assert_eq!(t.state, StatusState::Processing, "{on} {by} {kind}");
            assert_eq!(t.waits(), Some(WaitsOn::Agents));
            assert!(!t.answered, "it answers the question, not the task");
        }
    }
    // The Speaker decides for each office, but not what it asked itself.
    for on in ["chair", "speaker", "senator::other"] {
        let (mut log, root) = undecided(on);
        say_for_office(&mut log, Kind::Answer, "senator::claude", root);
        let t = task(&log, root);
        assert_eq!((t.waits(), t.answered), (Some(WaitsOn::Agents), false));
        assert_eq!(t.owner, None);

        let (mut log, root) = undecided(on);
        say_for_office(&mut log, Kind::Note, "senator::cursor", root);
        let left = (on != "speaker").then(|| addr(on));
        assert_eq!(owner(&log, root), left);
    }
    // What it passes on for a person answers the question, and what it answers in
    // the agent's place is the task's.
    for (instead_of, answered) in [("wendell", false), ("cursor", true)] {
        let (mut log, root) = undecided("speaker");
        let said = NewEvent::new(c(), Kind::Answer, addr("senator::claude"), "B").in_thread(root);
        let said = said.on_behalf_of(Address::senator(&path(instead_of)));
        log.push(said.with_meta(meta::FOR_OFFICE, serde_json::json!("speaker")));
        let t = task(&log, root);
        assert_eq!((t.waiting, t.answered), (None, answered), "{instead_of}");
    }
    // A person who chairs puts the thread on hold.
    let (mut log, root) = undecided("chair");
    chaired_by(&mut log, "wendell");
    let hold = StatusPayload::new(StatusState::Suspended);
    log.push(status(root, addr("senator::wendell"), hold));
    let t = task(&log, root);
    assert_eq!(
        (t.waiting.clone(), t.waits()),
        (None, Some(WaitsOn::Person))
    );
    // Not those who do not hold the office.
    for (on, by) in [
        ("speaker", "senator::lead"),
        ("chair", "senator::other"),
        ("senator::other", "senator::lead"),
    ] {
        let (mut log, root) = undecided(on);
        say(&mut log, Kind::Answer, by, root);
        assert_eq!(owner(&log, root), Some(addr(on)), "{by}");
    }
}

/// An office is held by whoever holds it then, also for a reader of the
/// thread alone.
#[test]
fn a_question_to_the_chair_is_for_whoever_chairs_by_then() {
    let (mut log, root) = undecided("chair");
    chaired_by(&mut log, "next");
    say(&mut log, Kind::Answer, "senator::lead", root);
    assert_eq!(owner(&log, root), Some(Address::Chair), "no longer chair");
    say(&mut log, Kind::Note, "senator::next", root);
    assert_eq!(owner(&log, root), None);
    chaired_by(&mut log, "lead");
    let whole = task(&log, root);
    #[cfg(feature = "memory")]
    {
        let chairs = crate::ChairFold::of(&log.0);
        let mut alone = TaskBoard::new(people()).chaired_by(chairs);
        for event in &log.0 {
            if event.seq == root || event.thread == Some(root) {
                alone.observe(event);
            }
        }
        assert_eq!(alone.get(root), Some(&whole));
    }
    assert_eq!(whole.waiting, None);
}

#[test]
fn a_chair_passes_a_question_on_in_the_name_of_who_asked() {
    let (mut log, root) = undecided("chair");
    let mut on = waits_for("speaker");
    on.reason = None;
    on.session = Some("s-lead".into());
    let passed = log.push(status(root, addr("senator::lead"), on));
    let t = task(&log, root);
    let waiting = t.waiting.clone().unwrap();
    assert_eq!((waiting.on, waiting.seq), (Address::Speaker, passed));
    assert_eq!(waiting.by, addr("senator::cursor"));
    assert_eq!(waiting.reason.as_deref(), Some("A or B?"));
    assert_eq!(t.reason.as_deref(), Some("A or B?"));
    assert_eq!(t.state, StatusState::Suspended);
    assert_eq!(t.owner, None, "it only dealt with a question");
    say(&mut log, Kind::Note, "senator::lead", root);
    assert_eq!(owner(&log, root), Some(Address::Speaker));
    // The one who asked needs it no more.
    let mut back = StatusPayload::new(StatusState::Processing);
    back.withdraw = true;
    from_agent(&mut log, root, back);
    let t = task(&log, root);
    assert_eq!((t.waiting, t.state), (None, StatusState::Processing));
}

/// A person hears what was asked, and from whom to take the answer.
#[test]
fn an_office_puts_a_question_to_a_person_in_its_own_name() {
    let (mut log, root) = undecided("speaker");
    let mut asks = StatusPayload::new(StatusState::Suspended);
    asks.escalated_to = Some(name("wendell"));
    asks.session = Some("s-claude".into());
    let asks = status(root, addr("senator::claude"), asks);
    let asked = log.push(asks.with_meta(meta::FOR_OFFICE, serde_json::json!("speaker")));
    let t = task(&log, root);
    let escalation = t.escalation.as_ref().unwrap();
    assert_eq!((&t.waiting, t.waits()), (&None, Some(WaitsOn::Person)));
    assert_eq!(
        (&escalation.by, escalation.seq),
        (&addr("senator::claude"), asked)
    );
    assert_eq!(escalation.reason.as_deref(), Some("A or B?"));
    assert_eq!(t.reason.as_deref(), Some("A or B?"));
    let told = t.waits_on_person(&name("wendell"), Seq(0)).unwrap();
    assert!(told.escalation.is_some());
    assert!(t.directed.iter().any(|d| d.line.contains("A or B?")));
    assert_eq!(t.owner, None);
    // It takes that back, and has not taken the work on by it.
    let mut back = StatusPayload::new(StatusState::Processing);
    back.withdraw = true;
    back.session = Some("s-claude".into());
    let back = status(root, addr("senator::claude"), back);
    log.push(back.with_meta(meta::FOR_OFFICE, serde_json::json!("speaker")));
    let t = task(&log, root);
    assert_eq!((t.waits(), t.owner), (Some(WaitsOn::Agents), None));
}

/// A thread keeps one question of one author, whoever it is put to.
#[test]
fn whoever_asks_again_gives_up_what_it_asked_before() {
    let (mut log, root) = undecided("chair");
    escalate(&mut log, root, "you, then");
    let t = task(&log, root);
    assert_eq!(
        (t.waiting.clone(), t.waits()),
        (None, Some(WaitsOn::Person))
    );
    let again = from_agent(&mut log, root, waits_for("speaker"));
    let t = task(&log, root);
    assert!(t.escalation.is_none() && t.directed.is_empty());
    assert_eq!(t.waiting.as_ref().map(|w| w.seq), Some(again));

    // Somebody else's question to a person stays, and comes first.
    let mut parked = StatusPayload::new(StatusState::Suspended);
    parked.escalated_to = Some(name("wendell"));
    log.push(status(root, Address::Speaker, parked));
    from_agent(&mut log, root, waits_for("chair"));
    let t = task(&log, root);
    assert!(t.escalation.is_some() && t.waiting.is_some());
    assert_eq!(t.waits(), Some(WaitsOn::Person));
    say(&mut log, Kind::Note, "senator::wendell", root);
    assert_eq!(task(&log, root).state, StatusState::Suspended);
    assert_eq!(owner(&log, root), Some(Address::Chair));
}

#[test]
fn only_its_author_withdraws_a_question() {
    let mut back = StatusPayload::new(StatusState::Processing);
    back.withdraw = true;
    let (mut log, root) = undecided("chair");
    log.push(status(root, addr("senator::other"), back.clone()));
    assert_eq!(owner(&log, root), Some(Address::Chair));
    log.push(status(root, Address::Committee, back));
    assert_eq!(owner(&log, root), None);
}

#[test]
fn a_thread_closed_taken_over_or_reassigned_waits_no_more() {
    let archive = StatusPayload::new(StatusState::Archived);
    let mut takeover = StatusPayload::new(StatusState::Suspended);
    takeover.takeover = Some(name("wendell"));
    for end in [archive, takeover] {
        let (mut log, root) = undecided("chair");
        let state = end.state;
        log.push(status(root, addr("senator::wendell"), end));
        let t = task(&log, root);
        assert_eq!((t.waiting, t.state), (None, state));
    }
    let (mut log, root) = undecided("chair");
    let mut assign = StatusPayload::new(StatusState::Processing);
    assign.next_owner = Some(addr("senator::other"));
    let assign = status(root, addr("senator::wendell"), assign);
    log.push(assign.with_meta(meta::THREAD_ASSIGNEE, serde_json::json!("senator::other")));
    let t = task(&log, root);
    assert_eq!(
        (t.waiting.as_ref(), t.state),
        (None, StatusState::Processing)
    );
    assert!(t.is_for(&path("other")));
}

/// One of two agents that share a task answers for itself, not only for the
/// other's question.
#[test]
fn an_answer_of_somebody_who_works_on_it_is_the_tasks() {
    let mut log = Log(Vec::new());
    let ask = NewEvent::new(c(), Kind::Request, addr("senator::wendell"), "do it");
    let root = log.push(ask.to(addr("senator::cursor")).to(addr("senator::other")));
    from_agent(&mut log, root, waits_for("senator::other"));
    say(&mut log, Kind::Answer, "senator::other", root);
    let t = task(&log, root);
    assert_eq!((t.waiting, t.state), (None, StatusState::Active));
    assert!(t.answered);
}

#[test]
fn a_status_puts_a_decision_to_one_place() {
    assert!(waits_for("chair").check().is_ok());
    let refused = |change: fn(&mut StatusPayload)| {
        let mut status = waits_for("chair");
        change(&mut status);
        status.check().is_err()
    };
    assert!(refused(|s| s.escalated_to = Some(name("wendell"))));
    assert!(refused(|s| s.takeover = Some(name("wendell"))));
    assert!(refused(|s| s.withdraw = true));
    assert!(refused(|s| s.state = StatusState::Archived));
    // Earlier versions ignore it, and this one leaves it out when absent.
    let plain = StatusPayload::new(StatusState::Suspended).value();
    assert_eq!(plain.get("waiting_on"), None);
}
