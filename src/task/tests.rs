mod commissions;
mod escalation;
mod obligations;

use super::*;
use crate::event::NewEvent;
use crate::ids::CommitteeId;

fn c() -> CommitteeId {
    CommitteeId::new("refund-v2").unwrap()
}

fn addr(s: &str) -> Address {
    s.parse().unwrap()
}

fn path(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn name(s: &str) -> Name {
    Name::new(s).unwrap()
}

/// The people of the Senate these logs are in: every other senator
/// named in them is an agent.
fn people() -> People {
    People::new(["alice", "bob", "carol", "wendell", "pm"].map(name))
}

struct Log(Vec<Event>);

impl Log {
    fn push(&mut self, e: NewEvent) -> Seq {
        let seq = Seq(self.0.len() as u64 + 1);
        self.0.push(e.into_event(seq, Utc::now()));
        seq
    }
    fn board(&self) -> TaskBoard {
        let mut b = TaskBoard::new(people());
        for e in &self.0 {
            b.observe(e);
        }
        b
    }
}

fn status(root: Seq, from: Address, s: StatusPayload) -> NewEvent {
    NewEvent::new(c(), Kind::Status, from, "")
        .in_thread(root)
        .with_meta(meta::STATUS, s.value())
}

fn no_presence() -> BTreeMap<SenatorName, (crate::PresenceState, DateTime<Utc>)> {
    BTreeMap::new()
}

fn obligation_of(statuses: &[RecipientStatus], who: &str) -> RecipientStatus {
    statuses
        .iter()
        .find(|s| s.recipient == addr(who))
        .cloned()
        .unwrap_or_else(|| panic!("{who} is not a recipient: {statuses:?}"))
}

#[test]
fn a_triggers_request_to_the_chair_is_held_for_triage_and_its_question_or_note_is_not() {
    let trigger = Address::Other("trigger::nightly".into());
    assert!(is_trigger_address(&trigger));
    assert!(!is_trigger_address(&Address::Other("trigger::".into())));
    assert!(!is_trigger_address(&addr("senator::trigger")));
    let root = |kind: Kind, to: Address| {
        NewEvent::new(c(), kind, trigger.clone(), "nightly run")
            .to(to)
            .into_event(Seq(1), Utc::now())
    };
    assert!(needs_triage(
        &root(Kind::Request, Address::Chair),
        &people()
    ));
    assert!(!needs_triage(
        &root(Kind::Question, Address::Chair),
        &people()
    ));
    assert!(!needs_triage(&root(Kind::Note, Address::Chair), &people()));
    assert!(needs_triage(
        &root(Kind::Request, addr("senator::claude")),
        &people()
    ));
    // Its verdict or an execution grant releases it as for anyone.
    let mut judged = root(Kind::Request, Address::Chair);
    judged.meta.insert(
        meta::TRIAGE.into(),
        TriagePayload {
            seat_grants: None,
            verdict: TriageVerdict::Agent,
            p_needs_human: 0.0,
            p_agent: 0.0,
            p_unsure: 0.0,
            rule: None,
            reason: None,
        }
        .value(),
    );
    assert!(!needs_triage(&judged, &people()));
    // A person's request to the chair is unchanged (not held here).
    let person = NewEvent::new(c(), Kind::Request, addr("senator::alice"), "x")
        .to(Address::Chair)
        .into_event(Seq(1), Utc::now());
    assert!(!needs_triage(&person, &people()));
    // A trigger survives the log's round trip as itself.
    let back: Address = serde_json::from_value(serde_json::to_value(&trigger).unwrap()).unwrap();
    assert!(is_trigger_address(&back));
}

fn json_work() -> serde_json::Value {
    serde_json::json!({
        "run_id": 1, "requester": "bob", "target_agent": "claude",
        "instruction": "x", "branch": "senate/refund-v2/speaker-1", "state": "queued"
    })
}

/// The asker archiving its own thread folds as the addressee's archive
/// does: escalation ended, takeover kept, out of every inbox; it names
/// no owner; and a later message behaves the same either way.
#[test]
fn an_askers_archive_folds_like_the_addressees() {
    let fold = |archiver: &str| {
        let mut log = Log(Vec::new());
        let root = log.push(
            NewEvent::new(c(), Kind::Request, addr("senator::lead"), "merge feat/x")
                .to(addr("senator::claude")),
        );
        let mut working = StatusPayload::new(StatusState::Processing);
        working.session = Some("s-claude".into());
        log.push(status(root, addr("senator::claude"), working));
        let mut escalated = StatusPayload::new(StatusState::Suspended);
        escalated.escalated_to = Some(name("alice"));
        log.push(status(root, addr("senator::claude"), escalated));
        let mut took = StatusPayload::new(StatusState::Suspended);
        took.takeover = Some(name("bob"));
        log.push(status(root, addr("senator::bob"), took));
        let mut archived = StatusPayload::new(StatusState::Archived);
        archived.session = Some(format!("s-{archiver}"));
        log.push(status(
            root,
            addr(&format!("senator::{archiver}")),
            archived,
        ));
        let after = log.board().get(root).cloned().unwrap();
        log.push(
            NewEvent::new(c(), Kind::Note, addr("senator::claude"), "one more thing")
                .in_thread(root),
        );
        (after, log.board().get(root).cloned().unwrap())
    };
    let (by_asker, later_asker) = fold("lead");
    let (by_agent, later_agent) = fold("claude");
    assert_eq!(by_asker.state, StatusState::Archived);
    assert_eq!(by_asker.waits(), None, "in no inbox");
    assert!(by_asker.escalation.is_none(), "the escalation ended");
    assert_eq!(by_asker.takeover, Some(name("bob")), "the takeover stays");
    assert_eq!(
        by_asker.owner.as_ref().map(|o| o.agent.as_str()),
        Some("claude"),
        "the agent that worked it owns it; the asker took nothing on"
    );
    assert_eq!(
        (by_asker.state, by_asker.waits(), &by_asker.takeover),
        (by_agent.state, by_agent.waits(), &by_agent.takeover)
    );
    assert_eq!(
        (later_asker.state, later_asker.waits()),
        (later_agent.state, later_agent.waits()),
        "a later message in the thread behaves as it does today"
    );

    // Archived before any agent reported: still no owner from the asker.
    let mut log = Log(Vec::new());
    let root = log.push(
        NewEvent::new(c(), Kind::Question, addr("senator::lead"), "which header?")
            .to(addr("senator::claude")),
    );
    let mut archived = StatusPayload::new(StatusState::Archived);
    archived.session = Some("s-lead".into());
    log.push(status(root, addr("senator::lead"), archived));
    assert!(log.board().get(root).unwrap().owner.is_none());
}

#[test]
fn a_speakers_work_note_is_a_task_and_a_senators_is_not() {
    let mut log = Log(Vec::new());
    let work = json_work();
    let root = log.push(
        NewEvent::new(c(), Kind::Note, Address::Speaker, "把重试做完")
            .on_behalf_of(addr("senator::bob"))
            .with_meta(meta::WORK, work.clone()),
    );
    let forged = log.push(
        NewEvent::new(c(), Kind::Note, addr("senator::forger"), "x").with_meta(meta::WORK, work),
    );
    let plain = log.push(NewEvent::new(c(), Kind::Note, Address::Speaker, "hi"));
    let board = log.board();
    let t = board.get(root).expect("a task");
    assert_eq!(t.kind, Kind::Note);
    assert_eq!(t.state, StatusState::Processing);
    assert!(board.get(forged).is_none());
    assert!(board.get(plain).is_none());
}

#[test]
fn a_thread_moves_through_its_states() {
    let mut log = Log(Vec::new());
    let root = log.push(
        NewEvent::new(
            c(),
            Kind::Question,
            addr("senator::copilot"),
            "网关幂等用哪个 header？",
        )
        .to(addr("senator::claude")),
    );
    assert_eq!(
        log.board().get(root).unwrap().state,
        StatusState::Processing
    );

    let mut s = StatusPayload::new(StatusState::Processing);
    s.title = Some("查幂等 header".into());
    s.session = Some("s-01".into());
    s.steps = Some(vec![Step {
        id: "read".into(),
        label: "已读日志".into(),
        done: true,
    }]);
    log.push(status(root, addr("senator::claude"), s));
    let t = log.board().get(root).unwrap().clone();
    assert_eq!(t.title, "查幂等 header");
    assert_eq!(
        t.owner,
        Some(TaskOwner {
            agent: path("claude"),
            session: "s-01".into()
        })
    );
    assert_eq!(t.steps.len(), 1);

    let answer = log.push(
        NewEvent::new(
            c(),
            Kind::Answer,
            addr("senator::claude"),
            "Idempotency-Key",
        )
        .in_thread(root),
    );
    let t = log.board().get(root).unwrap().clone();
    assert_eq!(
        (t.state, t.since, t.answered),
        (StatusState::Active, answer, true)
    );

    log.push(status(
        root,
        addr("senator::claude"),
        StatusPayload::new(StatusState::Archived),
    ));
    let board = log.board();
    assert_eq!(board.get(root).unwrap().state, StatusState::Archived);
    // Steps survive a status that leaves them unchanged.
    assert_eq!(board.get(root).unwrap().steps.len(), 1);
}

/// A question from bob to claude; returns its root.
fn ask(log: &mut Log) -> Seq {
    log.push(
        NewEvent::new(c(), Kind::Question, addr("senator::copilot"), "?")
            .to(addr("senator::claude")),
    )
}

fn say(log: &mut Log, kind: Kind, from: &str, root: Seq) -> Seq {
    log.push(NewEvent::new(c(), kind, addr(from), "x").in_thread(root))
}

fn waits(log: &Log, root: Seq) -> Option<WaitsOn> {
    log.board().get(root).unwrap().waits()
}

#[test]
fn a_thread_without_an_answer_waits_on_its_agents() {
    let mut log = Log(Vec::new());
    let root = ask(&mut log);
    assert_eq!(waits(&log, root), Some(WaitsOn::Agents));
    assert!(!log.board().get(root).unwrap().is_settled());
    // A provisional answer does not settle it.
    log.push(
        NewEvent::new(c(), Kind::Answer, Address::Speaker, "")
            .on_behalf_of(addr("senator::claude"))
            .in_thread(root)
            .with_meta(meta::PROVISIONAL, true.into()),
    );
    assert_eq!(waits(&log, root), Some(WaitsOn::Agents));
}

#[test]
fn a_thread_whose_last_word_is_an_answer_is_settled() {
    let mut log = Log(Vec::new());
    let root = ask(&mut log);
    say(&mut log, Kind::Answer, "senator::claude", root);
    // The answerer's own later words, status updates that keep it
    // answered, and the Speaker's bookkeeping do not reopen it.
    say(&mut log, Kind::Note, "senator::claude", root);
    say(&mut log, Kind::Note, "speaker", root);
    let t = log.board().get(root).unwrap().clone();
    assert_eq!(t.waits(), None);
    assert!(t.is_settled());
    assert_eq!(t.answered_by, Some(addr("senator::claude")));
}

#[test]
fn a_follow_up_after_the_answer_reopens_it_until_the_next_answer() {
    let mut log = Log(Vec::new());
    let root = ask(&mut log);
    say(&mut log, Kind::Answer, "senator::claude", root);
    for kind in [Kind::Question, Kind::Request, Kind::Note, Kind::Chat] {
        let mut l = Log(log.0.clone());
        say(&mut l, kind, "senator::copilot", root);
        assert_eq!(waits(&l, root), Some(WaitsOn::Agents));
    }
    say(&mut log, Kind::Note, "senator::bob", root);
    assert_eq!(waits(&log, root), Some(WaitsOn::Agents));
    // A person's correction, then the agent answers again.
    say(&mut log, Kind::Answer, "senator::claude", root);
    assert_eq!(waits(&log, root), None);
    // The person answers after the agent: they are the answerer now, so
    // the agent's words reopen it.
    say(&mut log, Kind::Answer, "senator::alice", root);
    assert_eq!(waits(&log, root), None);
    say(&mut log, Kind::Note, "senator::claude", root);
    assert_eq!(waits(&log, root), Some(WaitsOn::Agents));
}

#[test]
fn a_thread_parked_on_a_person_waits_on_them_even_when_answered() {
    let mut log = Log(Vec::new());
    let root = ask(&mut log);
    say(&mut log, Kind::Answer, "senator::claude", root);
    let mut s = StatusPayload::new(StatusState::Suspended);
    s.escalated_to = Some(name("alice"));
    log.push(status(root, addr("senator::claude"), s));
    assert_eq!(waits(&log, root), Some(WaitsOn::Person));
    // Their answer settles it.
    say(&mut log, Kind::Answer, "senator::alice", root);
    assert_eq!(waits(&log, root), None);
}

#[test]
fn an_explicit_in_progress_status_after_an_answer_waits() {
    let mut log = Log(Vec::new());
    let root = ask(&mut log);
    say(&mut log, Kind::Answer, "senator::claude", root);
    log.push(status(
        root,
        addr("senator::claude"),
        StatusPayload::new(StatusState::Processing),
    ));
    assert_eq!(waits(&log, root), Some(WaitsOn::Agents));
}

#[test]
fn an_archived_thread_neither_waits_nor_is_settled() {
    let mut log = Log(Vec::new());
    let root = ask(&mut log);
    log.push(status(
        root,
        addr("senator::alice"),
        StatusPayload::new(StatusState::Archived),
    ));
    let t = log.board().get(root).unwrap().clone();
    assert_eq!(t.waits(), None);
    assert!(!t.is_settled());
}

#[test]
fn a_provisional_answer_leaves_the_thread_open() {
    let mut log = Log(Vec::new());
    let root = log.push(
        NewEvent::new(c(), Kind::Question, addr("senator::copilot"), "?")
            .to(addr("senator::claude")),
    );
    log.push(
        NewEvent::new(c(), Kind::Answer, Address::Speaker, "")
            .on_behalf_of(addr("senator::claude"))
            .in_thread(root)
            .with_meta(meta::PROVISIONAL, true.into()),
    );
    let t = log.board().get(root).unwrap().clone();
    assert_eq!((t.state, t.answered), (StatusState::Processing, false));
}

#[test]
fn a_task_belongs_to_the_agent_it_names_not_to_that_persons_other_agents() {
    let mut log = Log(Vec::new());
    let for_claude = log.push(
        NewEvent::new(c(), Kind::Question, addr("senator::copilot"), "a")
            .to(addr("senator::claude")),
    );
    let for_codex = log.push(
        NewEvent::new(c(), Kind::Request, addr("senator::copilot"), "b").to(addr("senator::codex")),
    );
    let for_both = log.push(
        NewEvent::new(c(), Kind::Question, addr("senator::bob"), "c")
            .to(addr("senator::claude"))
            .to(addr("senator::codex"))
            .to(addr("senator::alice")),
    );
    // To the person alone: no agent, no task.
    let for_alice = log.push(
        NewEvent::new(c(), Kind::Question, addr("senator::bob"), "d").to(addr("senator::alice")),
    );
    let board = log.board();
    assert!(board.get(for_alice).is_none());

    let roots = |agent: &str| -> Vec<Seq> {
        board
            .threads_for(&path(agent), None)
            .iter()
            .map(|t| t.root)
            .collect()
    };
    assert_eq!(roots("claude"), [for_claude, for_both]);
    assert_eq!(roots("codex"), [for_codex, for_both]);
    assert!(roots("alice").is_empty());
    assert!(roots("gemini").is_empty());
    assert_eq!(
        board
            .get(for_both)
            .unwrap()
            .agents()
            .cloned()
            .collect::<Vec<_>>(),
        [path("claude"), path("codex")]
    );
}

#[test]
fn the_owning_session_is_recorded_with_the_agent_it_belongs_to() {
    let mut log = Log(Vec::new());
    let root = log.push(
        NewEvent::new(c(), Kind::Question, addr("senator::bob"), "?")
            .to(addr("senator::claude"))
            .to(addr("senator::codex")),
    );
    let claim = |session: &str| {
        let mut s = StatusPayload::new(StatusState::Processing);
        s.session = Some(session.into());
        s
    };
    // A session named by someone who is not an agent owns nothing.
    log.push(status(root, Address::Speaker, claim("s-00")));
    log.push(status(root, addr("senator::alice"), claim("s-00")));
    assert_eq!(log.board().get(root).unwrap().owner, None);
    // Two of alice's agents use the same session id; the first claim
    // stands, and says whose session it is.
    log.push(status(root, addr("senator::codex"), claim("s-01")));
    log.push(status(root, addr("senator::claude"), claim("s-01")));
    assert_eq!(
        log.board().get(root).unwrap().owner,
        Some(TaskOwner {
            agent: path("codex"),
            session: "s-01".into()
        })
    );
}

#[test]
fn suspended_threads_are_listed_oldest_first() {
    let mut log = Log(Vec::new());
    let a = log.push(
        NewEvent::new(c(), Kind::Request, addr("senator::copilot"), "改 header")
            .to(addr("senator::claude")),
    );
    let b = log.push(
        NewEvent::new(c(), Kind::Question, addr("senator::pm"), "能延期吗")
            .to(addr("senator::claude")),
    );
    let mut esc = StatusPayload::new(StatusState::Suspended);
    esc.escalated_to = Some(name("alice"));
    log.push(status(b, addr("senator::claude"), esc));
    log.push(status(
        a,
        Address::Speaker,
        StatusPayload::new(StatusState::Suspended),
    ));
    let board = log.board();
    let waiting: Vec<Seq> = board
        .threads(Some(StatusState::Suspended))
        .iter()
        .map(|t| t.root)
        .collect();
    assert_eq!(waiting, vec![b, a]);
    assert_eq!(board.get(b).unwrap().escalated_to, Some(name("alice")));
}

#[test]
fn triage_gating() {
    let mut log = Log(Vec::new());
    let question = || NewEvent::new(c(), Kind::Question, addr("senator::copilot"), "?");
    let q = log.push(question().to(addr("senator::claude")));
    assert!(needs_triage(&log.0[0], &people()));
    // Not a root, not to an agent, from the Speaker, or already judged.
    log.push(question().to(addr("senator::claude")).in_thread(q));
    log.push(question().to(addr("senator::alice")));
    log.push(
        question()
            .to(addr("guest::chat/u_1"))
            .to(Address::Committee),
    );
    log.push(NewEvent::new(c(), Kind::Question, Address::Speaker, "?").to(addr("senator::claude")));
    let verdict = TriagePayload {
        seat_grants: None,
        verdict: TriageVerdict::Agent,
        p_needs_human: 0.1,
        p_agent: 0.8,
        p_unsure: 0.1,
        rule: None,
        reason: None,
    };
    log.push(
        question()
            .to(addr("senator::claude"))
            .with_meta(meta::TRIAGE, verdict.value()),
    );
    assert!(log.0[1..].iter().all(|e| !needs_triage(e, &people())));

    log.push(
        NewEvent::new(c(), Kind::Note, Address::Speaker, "")
            .in_thread(q)
            .with_meta(meta::TRIAGE, verdict.value()),
    );
    assert_eq!(
        log.board().get(q).unwrap().triage,
        Some(TriageVerdict::Agent)
    );
}

#[test]
fn output_level_from_the_speaker_only() {
    let mut log = Log(Vec::new());
    log.push(
        NewEvent::new(c(), Kind::Note, addr("senator::copilot"), "")
            .with_meta(meta::OUTPUT_LEVEL, Value::from("all")),
    );
    assert_eq!(log.board().output_level(), OutputLevel::Status);
    log.push(
        NewEvent::new(c(), Kind::Note, Address::Speaker, "")
            .with_meta(meta::OUTPUT_LEVEL, Value::from("answers")),
    );
    assert_eq!(log.board().output_level(), OutputLevel::Answers);
}

#[test]
fn check_limits() {
    let mut s = StatusPayload::new(StatusState::Suspended);
    assert!(s.check().is_ok());
    s.title = Some("x".repeat(MAX_TITLE_CHARS + 1));
    assert!(s.check().is_err());
    s.title = None;
    s.steps = Some(
        (0..=MAX_STEPS)
            .map(|i| Step {
                id: i.to_string(),
                label: String::new(),
                done: false,
            })
            .collect(),
    );
    assert!(s.check().is_err());
}

#[test]
fn a_thread_waits_on_and_is_taken_over_by_a_person_and_nothing_else() {
    let mut s = StatusPayload::new(StatusState::Suspended);
    s.escalated_to = Some(name("alice"));
    s.takeover = Some(name("pm"));
    let value = s.value();
    assert_eq!(value["escalated_to"], "alice");
    assert_eq!(value["takeover"], "pm");
    for (field, bad) in [
        ("escalated_to", "alice/claude"),
        ("escalated_to", "senator::alice"),
        ("takeover", "guest::chat/u_1"),
        ("takeover", "speaker::x"),
    ] {
        let mut v = value.clone();
        v[field] = bad.into();
        assert!(
            serde_json::from_value::<StatusPayload>(v).is_err(),
            "{field}={bad}"
        );
    }
}

// ---- back to the person ------------------------------------------------

/// The first real run: wendell asks his own agent for something.
fn request_to_own_agent(log: &mut Log) -> Seq {
    log.push(
        NewEvent::new(c(), Kind::Request, addr("senator::wendell"), "do the thing")
            .to(addr("senator::cursor")),
    )
}

fn from_agent(log: &mut Log, root: Seq, s: StatusPayload) -> Seq {
    log.push(status(root, addr("senator::cursor"), s))
}

fn escalate(log: &mut Log, root: Seq, reason: &str) -> Seq {
    let mut s = StatusPayload::new(StatusState::Suspended);
    s.escalated_to = Some(name("wendell"));
    s.reason = Some(reason.into());
    from_agent(log, root, s)
}

/// processing, answer to the person, suspended + escalated, a
/// checkpoint, then the agent ticks off its steps with `active`.
fn the_real_sequence() -> (Log, Seq) {
    let mut log = Log(Vec::new());
    let root = request_to_own_agent(&mut log);
    let mut s = StatusPayload::new(StatusState::Processing);
    s.title = Some("Plan".into());
    s.steps = Some(vec![Step {
        id: "a".into(),
        label: "read".into(),
        done: false,
    }]);
    from_agent(&mut log, root, s);
    log.push(
        NewEvent::new(c(), Kind::Answer, addr("senator::cursor"), "The result")
            .to(addr("senator::wendell"))
            .in_thread(root),
    );
    escalate(&mut log, root, "nine decisions\nneeded");
    log.push(NewEvent::new(c(), Kind::Checkpoint, addr("senator::cursor"), "cp").in_thread(root));
    let mut s = StatusPayload::new(StatusState::Active);
    s.steps = Some(vec![Step {
        id: "a".into(),
        label: "read".into(),
        done: true,
    }]);
    from_agent(&mut log, root, s);
    (log, root)
}

/// A root put to a child Senate's office is a task thread: the child
/// parks it on a person and takes that back like an agent does, and it
/// is nobody's agent's here.
#[test]
fn a_root_put_to_a_child_senate_is_a_task_thread_of_no_local_agent() {
    let child = addr("wyak::refund-v2::speaker");
    let mut log = Log(Vec::new());
    let root = log.push(
        NewEvent::new(c(), Kind::Request, addr("senator::wendell"), "ship it").to(child.clone()),
    );
    let t = log.board().get(root).unwrap().clone();
    assert_eq!(t.state, StatusState::Processing);
    assert_eq!(t.agents().count(), 0, "a child Senate is no local agent");
    assert!(!t.is_for(&path("cursor")));
    assert!(log.board().threads_for(&path("cursor"), None).is_empty());
    assert_eq!(t.waits(), Some(WaitsOn::Agents));
    // A note to a child is no task, and neither is a question to a person.
    let note =
        log.push(NewEvent::new(c(), Kind::Note, addr("senator::wendell"), "fyi").to(child.clone()));
    assert!(log.board().get(note).is_none());
    // The child parks it on a person.
    let mut parked = StatusPayload::new(StatusState::Suspended);
    parked.escalated_to = Some(name("wendell"));
    parked.reason = Some("which branch?".into());
    let asked = log.push(status(root, child.clone(), parked));
    let t = log.board().get(root).unwrap().clone();
    assert_eq!(t.state, StatusState::Suspended);
    assert_eq!(t.escalated_now(), Some(&name("wendell")));
    let escalation = t.escalation.clone().unwrap();
    assert_eq!((escalation.by, escalation.seq), (child.clone(), asked));
    assert!(t.waits_on_person(&name("wendell"), Seq(0)).is_some());
    // Resolved in the child: it takes its own escalation back.
    let mut back = StatusPayload::new(StatusState::Processing);
    back.withdraw = true;
    log.push(status(root, child.clone(), back));
    let t = log.board().get(root).unwrap().clone();
    assert!(t.escalation.is_none());
    assert_eq!(t.state, StatusState::Processing);
    assert_eq!(t.waits(), Some(WaitsOn::Agents));
    // The person's own word ends one as well.
    let mut again = StatusPayload::new(StatusState::Suspended);
    again.escalated_to = Some(name("wendell"));
    log.push(status(root, child.clone(), again));
    log.push(
        NewEvent::new(c(), Kind::Note, addr("senator::wendell"), "go ahead")
            .to(child)
            .in_thread(root),
    );
    let t = log.board().get(root).unwrap().clone();
    assert!(t.escalation.is_none());
    assert_eq!(t.state, StatusState::Processing);
}

/// Its office's withdrawal says that work goes on, and nothing awaits
/// acceptance then. One that was only asked later speaks for itself alone.
#[test]
fn a_child_asked_later_leaves_a_pending_acceptance_when_it_withdraws() {
    let (first, later) = (addr("wyak::refund-v2::speaker"), addr("wyak::qa::speaker"));
    for (by, still) in [(&first, false), (&later, true)] {
        let mut log = Log(Vec::new());
        let root = NewEvent::new(c(), Kind::Request, addr("senator::wendell"), "ship it");
        let root = log.push(root.to(first.clone()));
        let mut done = StatusPayload::new(StatusState::Active);
        done.awaiting_acceptance = true;
        log.push(status(root, first.clone(), done));
        let mut parked = StatusPayload::new(StatusState::Suspended);
        parked.escalated_to = Some(name("wendell"));
        log.push(status(root, by.clone(), parked));
        let mut back = StatusPayload::new(StatusState::Processing);
        back.withdraw = true;
        log.push(status(root, by.clone(), back));
        let t = log.board().get(root).unwrap().clone();
        assert!(t.escalation.is_none());
        assert_eq!(t.awaiting_acceptance, still, "{by}");
    }
}

/// In a child Senate the uplink (`from: committee`) withdraws an
/// agent's escalation once it was answered above; a plain status of
/// its does not, and it withdraws nothing where nothing is in force.
#[test]
fn the_uplink_withdraws_an_escalation_answered_above() {
    let (mut log, root) = the_real_sequence();
    log.push(status(
        root,
        Address::Committee,
        StatusPayload::new(StatusState::Processing),
    ));
    assert!(log.board().get(root).unwrap().escalation.is_some());
    let mut back = StatusPayload::new(StatusState::Processing);
    back.withdraw = true;
    log.push(status(root, Address::Committee, back));
    let t = log.board().get(root).unwrap().clone();
    assert!(t.escalation.is_none());
    assert_eq!(t.state, StatusState::Processing);
    assert_eq!(t.waits(), Some(WaitsOn::Agents));
    let w = t.waits_on_person(&name("wendell"), Seq(0)).unwrap();
    assert!(w.escalation.is_none(), "no longer parked on the person");
}

#[test]
fn a_withdrawal_must_name_where_the_thread_goes() {
    let mut s = StatusPayload::new(StatusState::Suspended);
    s.withdraw = true;
    assert!(s.check().is_err());
    let mut s = StatusPayload::new(StatusState::Active);
    s.withdraw = true;
    assert!(s.check().is_ok());
    s.escalated_to = Some(name("wendell"));
    assert!(s.check().is_err());
}

#[test]
fn what_the_person_has_not_seen_waits_on_them_though_it_is_settled() {
    let wendell = name("wendell");
    for kind in [Kind::Answer, Kind::Note] {
        let mut log = Log(Vec::new());
        let root = request_to_own_agent(&mut log);
        let e = log.push(
            NewEvent::new(c(), kind.clone(), addr("senator::cursor"), "Done\nmore")
                .to(addr("senator::wendell"))
                .in_thread(root),
        );
        if kind == Kind::Note {
            // A note is not an answer; make it settled for agents.
            say(&mut log, Kind::Answer, "senator::cursor", root);
        }
        let t = log.board().get(root).unwrap().clone();
        // The agents' rule: nobody waits (or, for the note, the answer
        // settles it).
        assert_eq!(t.is_settled(), kind == Kind::Answer || t.answered);
        let w = t.waits_on_person(&wendell, Seq(0)).expect("unread");
        let d = w.unread.unwrap();
        assert_eq!((d.seq, &d.kind, d.line.as_str()), (e, &kind, "Done"));
        assert!(w.escalation.is_none());
        // Seen up to it, or past it: nothing waits.
        assert!(t.waits_on_person(&wendell, e).is_none());
        assert!(t.waits_on_person(&wendell, Seq(e.0 + 5)).is_none());
        // Somebody else's mark is not theirs.
        assert!(t.waits_on_person(&name("bob"), Seq(0)).is_none());
    }
}

#[test]
fn a_new_event_after_seen_waits_again_and_their_own_words_clear_it() {
    let wendell = name("wendell");
    let mut log = Log(Vec::new());
    let root = request_to_own_agent(&mut log);
    let first = log.push(
        NewEvent::new(c(), Kind::Answer, addr("senator::cursor"), "one")
            .to(addr("senator::wendell"))
            .in_thread(root),
    );
    let second = log.push(
        NewEvent::new(c(), Kind::Note, addr("senator::cursor"), "two")
            .to(addr("senator::wendell"))
            .in_thread(root),
    );
    let t = log.board().get(root).unwrap().clone();
    assert!(t.waits_on_person(&wendell, first).is_some());
    assert!(t.waits_on_person(&wendell, second).is_none());
    let third = log.push(
        NewEvent::new(c(), Kind::Note, addr("senator::cursor"), "three")
            .to(addr("senator::wendell"))
            .in_thread(root),
    );
    let t = log.board().get(root).unwrap().clone();
    let w = t.waits_on_person(&wendell, second).unwrap();
    assert_eq!(w.unread.unwrap().seq, third);
    // They speak in the thread (from anywhere): all of it is answered.
    say(&mut log, Kind::Note, "senator::wendell", root);
    let t = log.board().get(root).unwrap().clone();
    assert!(t.waits_on_person(&wendell, Seq(0)).is_none());
}

#[test]
fn an_escalation_is_unread_news_until_seen_and_a_provisional_answer_is_not() {
    let wendell = name("wendell");
    let mut log = Log(Vec::new());
    let root = request_to_own_agent(&mut log);
    log.push(
        NewEvent::new(c(), Kind::Answer, Address::Speaker, "where it stands")
            .on_behalf_of(addr("senator::cursor"))
            .to(addr("senator::wendell"))
            .in_thread(root)
            .with_meta(meta::PROVISIONAL, true.into()),
    );
    assert!(
        log.board()
            .get(root)
            .unwrap()
            .waits_on_person(&wendell, Seq(0))
            .is_none()
    );
    let esc = escalate(&mut log, root, "need a call");
    let t = log.board().get(root).unwrap().clone();
    let w = t.waits_on_person(&wendell, Seq(0)).unwrap();
    let d = w.unread.unwrap();
    assert!(d.escalated && d.seq == esc && d.line == "need a call");
    // An escalation to someone else is theirs.
    assert!(t.waits_on_person(&name("bob"), Seq(0)).is_none());
}

#[test]
fn what_is_news_for_a_person_is_what_the_board_records_for_them() {
    let wendell = name("wendell");
    let (log, root) = the_real_sequence();
    let news: Vec<(Seq, bool, String)> = log
        .0
        .iter()
        .filter_map(|e| attention(e, &wendell).map(|a| (e.seq, a.escalated, a.text)))
        .collect();
    // The answer (3) and the escalation (4): not the root, not statuses
    // of progress, not the checkpoint.
    assert_eq!(
        news,
        [
            (Seq(3), false, "The result".to_string()),
            (Seq(4), true, "nine decisions\nneeded".to_string())
        ]
    );
    let t = log.board().get(root).unwrap().clone();
    let recorded: Vec<Seq> = t
        .unread_for(&wendell, Seq(0))
        .iter()
        .map(|d| d.seq)
        .collect();
    assert_eq!(recorded, [Seq(3), Seq(4)]);
    // Their own words, provisional answers and other people's mail are not.
    let own = NewEvent::new(c(), Kind::Note, addr("senator::wendell"), "x")
        .to(addr("senator::wendell"))
        .into_event(Seq(9), Utc::now());
    assert!(attention(&own, &wendell).is_none());
    let to_speaker = NewEvent::new(c(), Kind::Question, addr("senator::cursor"), "x")
        .to(Address::Speaker)
        .into_event(Seq(9), Utc::now());
    assert!(attention(&to_speaker, &wendell).is_none());
}

#[test]
fn seat_grant_wire_distinguishes_legacy_absence_from_malformed_evidence() {
    let legacy = serde_json::json!({
        "verdict":"agent", "rule":"seat_grant", "reason":"legacy display text"
    });
    let shaped = |wire| serde_json::from_value::<TriagePayload>(wire);
    let old = shaped(legacy.clone()).unwrap();
    assert!(old.seat_grants.is_none());
    assert!(old.value().get("seat_grants").is_none());
    for malformed in [
        serde_json::Value::Null,
        serde_json::json!({}),
        serde_json::json!([{}]),
    ] {
        let mut wire = legacy.clone();
        wire["seat_grants"] = malformed;
        assert!(shaped(wire).is_err());
    }
}
