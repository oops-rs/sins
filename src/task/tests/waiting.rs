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
            let said = NewEvent::new(c(), kind.clone(), addr(by), "B").in_thread(root);
            log.push(if kind == Kind::Request {
                said.to(addr("senator::cursor"))
            } else {
                said.to(addr("senator::codex"))
            });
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
    let mut asks = names("wendell");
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
    let passed_on = escalation.passed_on.clone().unwrap();
    assert_eq!(
        (passed_on.on, passed_on.by),
        (Address::Speaker, addr("senator::cursor"))
    );
    // It takes that back and is asked again, and has not taken the work on by it.
    let mut back = StatusPayload::new(StatusState::Processing);
    back.withdraw = true;
    back.session = Some("s-claude".into());
    let back = status(root, addr("senator::claude"), back);
    let before = log.0.clone();
    let again = log.push(back.with_meta(meta::FOR_OFFICE, serde_json::json!("speaker")));
    let t = task(&log, root);
    assert_eq!((t.escalation, t.owner), (None, None));
    let waiting = t.waiting.unwrap();
    assert_eq!((waiting.on, waiting.seq), (Address::Speaker, again));
    assert_eq!(waiting.ts, log.0.last().unwrap().ts);
    assert_eq!(waiting.by, addr("senator::cursor"));
    assert_eq!(waiting.reason.as_deref(), Some("A or B?"));
    assert_eq!(
        (t.state, t.reason.as_deref()),
        (StatusState::Suspended, Some("A or B?"))
    );
    assert!(t.directed.is_empty());

    // Whoever asked first can ask something else too, and take all of it back.
    let mut log = Log(before.clone());
    from_agent(&mut log, root, waits_for("chair"));
    let t = task(&log, root);
    assert_eq!(t.waiting.unwrap().on, Address::Chair);
    assert_eq!(t.escalation.unwrap().to, name("wendell"));
    let both = log.0.clone();
    let mut mine = StatusPayload::new(StatusState::Processing);
    mine.withdraw = true;
    from_agent(&mut log, root, mine.clone());
    let t = task(&log, root);
    assert_eq!((t.waits(), t.escalation), (Some(WaitsOn::Agents), None));
    // Then the office is not asked again: it is something else by now.
    let mut log = Log(both);
    log.push(status(root, addr("senator::claude"), mine));
    let t = task(&log, root);
    assert_eq!(t.escalation, None);
    assert_eq!(t.waiting.unwrap().on, Address::Chair);

    // The person's answer is for the question, not for the task.
    for kind in [Kind::Answer, Kind::Note] {
        let mut log = Log(before.clone());
        say(&mut log, kind, "senator::wendell", root);
        let t = task(&log, root);
        assert_eq!((t.waits(), t.answered), (Some(WaitsOn::Agents), false));
        assert_eq!((t.state, t.escalation), (StatusState::Processing, None));
    }
}

/// It puts those to work whom it names, and tells whoever asked nothing.
#[test]
fn a_request_to_somebody_else_answers_no_question() {
    let asks = |log: &mut Log, by: &str, root: Seq, to: &str| {
        let request = NewEvent::new(c(), Kind::Request, addr(by), "look into it");
        log.push(request.in_thread(root).to(addr(to)));
    };
    let (mut log, root) = undecided("chair");
    asks(&mut log, "senator::lead", root, "senator::codex");
    assert_eq!(owner(&log, root), Some(Address::Chair));
    assert_eq!(task(&log, root).state, StatusState::Suspended);

    // Nor does what the person asks for who has the question by now.
    let (mut log, root) = undecided("speaker");
    log.push(status(root, Address::Speaker, names("wendell")));
    asks(&mut log, "senator::wendell", root, "senator::codex");
    assert_eq!(task(&log, root).waits(), Some(WaitsOn::Person));
    asks(&mut log, "senator::wendell", root, "senator::cursor");
    assert_eq!(task(&log, root).waits(), Some(WaitsOn::Agents));

    // A person's own request ended what was put to them directly in every version.
    let mut log = Log(Vec::new());
    let root = request_to_own_agent(&mut log);
    escalate(&mut log, root, "A or B?");
    asks(&mut log, "senator::wendell", root, "senator::codex");
    assert_eq!(task(&log, root).escalation, None);
}

fn names(person: &str) -> StatusPayload {
    let mut status = StatusPayload::new(StatusState::Suspended);
    status.escalated_to = Some(name(person));
    status
}

/// Whoever puts a question elsewhere than it was put before, it stays the question
/// of whoever asked first.
#[test]
fn a_question_can_go_elsewhere_than_it_went_first() {
    let first = |log: &Log, root| {
        let t = task(log, root);
        let asked = (t.waiting).or_else(|| Some(*t.escalation?.passed_on?));
        asked.map(|asked| (asked.by, asked.reason.unwrap()))
    };
    let mut asks_other = waits_for("senator::other");
    asks_other.reason = None;
    let mut asks_chair = waits_for("chair");
    asks_chair.reason = None;
    let speaker = || Address::Speaker;
    let own_name = || addr("senator::claude");
    let wendell = || addr("senator::wendell");
    // The office, in either of its voices, and the person who was asked.
    for (by, next, waits) in [
        (speaker(), names("carol"), WaitsOn::Person),
        (own_name(), names("carol"), WaitsOn::Person),
        (wendell(), names("carol"), WaitsOn::Person),
        (
            speaker(),
            asks_other.clone(),
            WaitsOn::Decision {
                owner: addr("senator::other"),
            },
        ),
        (
            wendell(),
            asks_chair,
            WaitsOn::Decision {
                owner: Address::Chair,
            },
        ),
    ] {
        let (mut log, root) = undecided("speaker");
        log.push(status(root, speaker(), names("wendell")));
        let to = next.escalated_to.clone();
        log.push(status(root, by.clone(), next));
        let t = task(&log, root);
        assert_eq!(t.waits(), Some(waits), "{by}");
        let asked = t.escalation.map(|asked| (asked.to, asked.by));
        assert_eq!(asked, to.map(|to| (to, by)));
        let cursors = (addr("senator::cursor"), "A or B?".to_owned());
        assert_eq!(first(&log, root), Some(cursors));
    }
    // What the person then says is no reason, and asking something else is no
    // passing on.
    let (mut log, root) = undecided("speaker");
    let mut asks = names("wendell");
    asks.reason = Some("I suggest A".into());
    log.push(status(root, speaker(), asks));
    assert_eq!(task(&log, root).reason.as_deref(), Some("I suggest A"));
    let before = log.0.clone();
    let mut other = waits_for("chair");
    other.reason = Some("C?".into());
    log.push(status(root, addr("senator::other"), other));
    let t = task(&log, root);
    let asked = t.waiting.unwrap();
    assert_eq!(
        (asked.by, asked.reason.as_deref()),
        (addr("senator::other"), Some("C?"))
    );
    assert!(t.escalation.unwrap().passed_on.is_some());
    let mut back = StatusPayload::new(StatusState::Processing);
    let mut log = Log(before.clone());
    log.push(status(root, wendell(), back.clone()));
    assert_eq!(task(&log, root).reason, None);
    back.withdraw = true;
    let mut log = Log(before);
    log.push(status(root, speaker(), back));
    assert_eq!(task(&log, root).reason.as_deref(), Some("A or B?"));
    // What it asks a person directly is not passed on.
    let (mut log, root) = undecided("speaker");
    log.push(status(root, speaker(), names("wendell")));
    from_agent(&mut log, root, names("carol"));
    assert_eq!(first(&log, root), None);
    say(&mut log, Kind::Answer, "senator::carol", root);
    assert!(task(&log, root).answered);
    // Closing the thread is no word on the question.
    for asks_a_person in [false, true] {
        let (mut log, root) = undecided("speaker");
        if asks_a_person {
            log.push(status(root, speaker(), names("wendell")));
        }
        let archives = StatusPayload::new(StatusState::Archived);
        log.push(status(root, speaker(), archives));
        let t = task(&log, root);
        assert_eq!((t.waits(), t.reason), (None, None));
    }
}

/// The Senate above says here only that the person there has spoken. Whoever put it
/// to them heard what they said, and whoever asked first did not.
#[test]
fn an_answer_from_the_senate_above_is_for_the_office_to_give() {
    let (mut log, root) = undecided("speaker");
    log.push(status(root, Address::Speaker, names("wendell")));
    let mut over = StatusPayload::new(StatusState::Processing);
    over.withdraw = true;
    log.push(status(root, Address::Committee, over));
    assert_eq!(owner(&log, root), Some(Address::Speaker));
    let asked = task(&log, root).waiting.unwrap();
    assert_eq!(asked.by, addr("senator::cursor"));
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
    let mut assign = StatusPayload::new(StatusState::Processing);
    assign.next_owner = Some(addr("senator::other"));
    let assign = |root| {
        let assign = status(root, addr("senator::wendell"), assign.clone());
        assign.with_meta(meta::THREAD_ASSIGNEE, serde_json::json!("senator::other"))
    };
    for asks_a_person in [false, true] {
        let (mut log, root) = undecided("chair");
        if asks_a_person {
            log.push(status(root, Address::Speaker, names("carol")));
        }
        log.push(assign(root));
        let t = task(&log, root);
        assert_eq!(
            (t.waiting.as_ref(), t.state),
            (None, StatusState::Processing)
        );
        assert!(t.escalation.is_none() && t.directed.is_empty());
        assert!(t.is_for(&path("other")));
    }
    // What the former agent asked a person itself stays, as in every version.
    let mut log = Log(Vec::new());
    let root = request_to_own_agent(&mut log);
    escalate(&mut log, root, "A or B?");
    log.push(assign(root));
    assert_eq!(task(&log, root).waits(), Some(WaitsOn::Person));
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
