use chrono::{Duration, Utc};
use serde_json::json;

use super::*;
use crate::continuity::{CheckpointFiles, PresencePayload, presence_event};
use crate::event::{BindingPayload, GroupRole, NewEvent};

fn c() -> CommitteeId {
    CommitteeId::new("refund-v2").unwrap()
}

fn addr(s: &str) -> Address {
    s.parse().unwrap()
}

struct Log(Vec<Event>);

impl Log {
    fn push(&mut self, e: NewEvent) -> Seq {
        self.push_at(e, Utc::now())
    }
    fn push_at(&mut self, e: NewEvent, ts: DateTime<Utc>) -> Seq {
        let seq = Seq(self.0.len() as u64 + 1);
        self.0.push(e.into_event(seq, ts));
        seq
    }
}

fn ev(kind: Kind, from: &str, body: &str) -> NewEvent {
    NewEvent::new(c(), kind, addr(from), body)
}

fn bind(action: BindingAction, group: &str) -> NewEvent {
    ev(Kind::Binding, "speaker", "").with_binding(&BindingPayload {
        action,
        platform: "chat".into(),
        group_id: group.into(),
        group_name: Some(format!("{group} 群")),
        role: GroupRole::People,
    })
}

/// Thread 797 item 7: a question to a seat that is gone closes when
/// the Speaker says so in its thread; nobody else's note closes it.
#[test]
fn a_seat_removed_note_from_the_speaker_closes_the_question() {
    let mut log = Log(Vec::new());
    let gone = log.push(
        ev(Kind::Question, "speaker", "退款服务怎么部署？")
            .to(Address::Child {
                senate: crate::Name::new("bob-desk").unwrap(),
                committee: c(),
            })
            .on_behalf_of(addr("senator::wendell"))
            .with_meta(
                meta::INTENDED,
                json!("/vm/bob-desk::refund-v2::senator::codex"),
            ),
    );
    let kept =
        log.push(ev(Kind::Question, "senator::claude", "重试几次？").to(addr("senator::copilot")));
    log.push(
        ev(Kind::Note, "senator::claude", "fake")
            .in_thread(kept)
            .with_meta(meta::SEAT_REMOVED, json!("senator::copilot")),
    );
    let mut builder = BriefBuilder::new(c());
    for e in &log.0 {
        builder.observe(e);
    }
    let open: Vec<_> = builder.open_questions().map(|q| q.seq).collect();
    assert_eq!(open, [gone, kept]);
    assert_eq!(
        builder.brief().open_questions[0]
            .intended
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("/vm/bob-desk::refund-v2::senator::codex")
    );
    log.push(
        ev(Kind::Note, "speaker", "该席位已不在本委员会。")
            .in_thread(gone)
            .to(addr("senator::wendell"))
            .with_meta(
                meta::SEAT_REMOVED,
                json!("/vm/bob-desk::refund-v2::senator::codex"),
            ),
    );
    let brief = Brief::from_events(c(), &log.0);
    let open: Vec<_> = brief.open_questions.iter().map(|q| q.seq).collect();
    assert_eq!(open, [kept]);
}

/// A permission-prompt notice is a question to the chair that nobody
/// answers: it is closed by an archived status once the prompt is
/// settled, and stayed in the brief for good.
#[test]
fn an_archived_thread_is_no_longer_an_open_question() {
    let status = |root: Seq, state: StatusState| {
        ev(Kind::Status, "senator::codex", "")
            .in_thread(root)
            .with_meta(meta::STATUS, StatusPayload::new(state).value())
    };
    let mut log = Log(Vec::new());
    let notice = log.push(
        ev(
            Kind::Question,
            "senator::codex",
            "has a permission prompt waiting",
        )
        .to(addr("chair")),
    );
    let kept =
        log.push(ev(Kind::Question, "senator::claude", "重试几次？").to(addr("senator::copilot")));
    // Progress on a thread leaves it open.
    log.push(status(kept, StatusState::Processing));
    log.push(status(notice, StatusState::Archived));
    let open = |log: &Log| -> Vec<Seq> {
        Brief::from_events(c(), &log.0)
            .open_questions
            .iter()
            .map(|q| q.seq)
            .collect()
    };
    assert_eq!(open(&log), [kept]);

    // Taken up again, it is open again; answered, it is closed for good.
    log.push(status(notice, StatusState::Processing));
    assert_eq!(open(&log), [notice, kept]);
    log.push(status(notice, StatusState::Archived));
    log.push(ev(Kind::Answer, "senator::claude", "allowed").in_thread(notice));
    log.push(status(notice, StatusState::Active));
    assert_eq!(open(&log), [kept]);
}

#[test]
fn a_question_handed_to_a_new_seat_counts_it_among_its_recipients() {
    let mut log = Log(Vec::new());
    let q =
        log.push(ev(Kind::Question, "senator::claude", "重试几次？").to(addr("senator::copilot")));
    log.push(
        ev(Kind::Question, "senator::wendell", "handed over")
            .in_thread(q)
            .to(addr("senator::codex"))
            .with_meta(meta::HANDED_TO, json!("codex")),
    );
    // Handed twice to the same seat: listed once.
    log.push(
        ev(Kind::Note, "senator::wendell", "again")
            .in_thread(q)
            .with_meta(meta::HANDED_TO, json!("senator::codex")),
    );
    let brief = Brief::from_events(c(), &log.0);
    assert_eq!(brief.open_questions.len(), 1);
    assert_eq!(
        brief.open_questions[0].to,
        [addr("senator::copilot"), addr("senator::codex")]
    );
}

#[test]
fn a_supersession_that_arrives_first_still_applies() {
    let mut log = Log(Vec::new());
    log.push(ev(Kind::Decision, "senator::pm", "A").with_meta(meta::SUPERSEDES, json!([2])));
    log.push(ev(Kind::Decision, "senator::pm", "B"));
    let brief = Brief::from_events(c(), &log.0);
    assert_eq!(
        brief
            .decisions
            .iter()
            .map(|d| d.body.as_str())
            .collect::<Vec<_>>(),
        ["A"]
    );
}

#[test]
fn incremental_equals_whole_and_overlap_is_ignored() {
    let mut log = Log(Vec::new());
    for i in 0..40 {
        log.push(ev(Kind::Decision, "senator::pm", &format!("d{i}")));
    }
    let mut b = BriefBuilder::new(c());
    for e in &log.0[..25] {
        b.observe(e);
    }
    for e in &log.0[10..] {
        b.observe(e);
    }
    let whole = Brief::from_events(c(), &log.0);
    assert_eq!(b.brief(), whole);
    assert_eq!(whole.decisions.len(), MAX_DECISIONS);
    assert_eq!(whole.decisions[0].body, "d10");
}

fn checkpoint_payload() -> CheckpointPayload {
    CheckpointPayload {
        branch: "senate/refund-v2/alice".into(),
        commit: "a41f9c2deadbeef".into(),
        pushed: false,
        remote_url: None,
        files: CheckpointFiles::default(),
        session_transcript: false,
        trigger: CheckpointTrigger::Handoff,
    }
}

/// A log that fills every section of the brief.
fn full_log(now: DateTime<Utc>) -> Log {
    let mut log = Log(Vec::new());
    log.push_at(
        ev(Kind::Checkpoint, "senator::claude", "幂等键做完了")
            .with_meta(meta::CHECKPOINT, checkpoint_payload().value()),
        now - Duration::minutes(3),
    );
    let since = "2026-11-16T09:00:00Z".parse().unwrap();
    log.push(presence_event(
        c(),
        &PresencePayload {
            dir: None,
            branch: None,
            hosted: None,
            paused: false,
            agent: "copilot".parse().unwrap(),
            state: PresenceState::Disconnected,
            since,
            since_seq: Seq(1),
            previous: Some(PresenceState::Online),
            last_seen: None,
            cursor: Some(Seq(0)),
            lag: Some(14),
            new_owner: None,
        },
    ));
    log.push(bind(BindingAction::Bind, "backend"));
    log.push_at(
        ev(Kind::Decision, "speaker", "cap is 30 days").on_behalf_of(addr("senator::pm")),
        "2026-11-15T08:00:00Z".parse().unwrap(),
    );
    log.push(
        ev(Kind::Question, "senator::copilot", "how many\nretries?")
            .to(addr("senator::claude"))
            .to(addr("senator::alice")),
    );
    log.push(ev(Kind::Chat, "guest::chat/u_8f3a", "when does it ship?"));
    log.push(ev(Kind::Note, "speaker", "1. ship it").with_meta(meta::BRIEF_TOP, json!(true)));
    log
}

#[test]
fn checkpoints_and_presence_show_in_the_brief() {
    let now = Utc::now();
    let brief = Brief::from_events(c(), &full_log(now).0);
    assert_eq!(brief.checkpoints[0].seq, Seq(1));
    assert_eq!(
        brief.checkpoints[0].agent,
        "claude".parse::<SenatorName>().unwrap()
    );
    assert_eq!(brief.checkpoints[0].pushed, Some(false));
    assert_eq!(brief.presence.len(), 1);
    assert!(
        brief
            .participants
            .iter()
            .all(|p| p.address != Address::Committee && p.address != Address::Speaker),
        "the server's presence and the Speaker are not participants"
    );
    assert!(
        brief
            .participants
            .iter()
            .any(|p| p.address == addr("guest::chat/u_8f3a")),
        "a guest who spoke is"
    );
}

#[test]
fn each_agent_has_its_own_checkpoint_and_the_speaker_none() {
    let mut log = Log(Vec::new());
    let cp = |from: &str, body: &str| {
        ev(Kind::Checkpoint, from, body).with_meta(meta::CHECKPOINT, checkpoint_payload().value())
    };
    log.push(cp("senator::claude", "one"));
    log.push(cp("senator::codex", "two"));
    log.push(cp("senator::claude", "three"));
    // A person's would be refused by the server; the Speaker's is no
    // agent's.
    log.push(cp("speaker", "not an agent"));
    let brief = Brief::from_events(c(), &log.0);
    assert_eq!(
        brief
            .checkpoints
            .iter()
            .map(|c| (c.agent.to_string(), c.body.as_str()))
            .collect::<Vec<_>>(),
        [
            ("codex".to_string(), "two"),
            ("claude".to_string(), "three")
        ]
    );
}

fn checkpoint_with_decisions(agent: &str, body: &str, decisions: &str) -> NewEvent {
    let mut payload = checkpoint_payload();
    payload.files.decisions = Some(decisions.into());
    ev(Kind::Checkpoint, agent, body).with_meta(meta::CHECKPOINT, payload.value())
}

/// A later checkpoint repeating the same DECISIONS text (a commit
/// checkpoint) does not re-date it: an 11-hour-old note is never shown
/// as written minutes ago. Changed text is dated anew.
#[test]
fn unchanged_decision_notes_keep_the_time_they_were_written() {
    let now = Utc::now();
    let cp = |decisions: &str| {
        let mut payload = checkpoint_payload();
        payload.files.decisions = Some(decisions.to_owned());
        ev(Kind::Checkpoint, "senator::main", "progress")
            .with_meta(meta::CHECKPOINT, payload.value())
    };
    let mut log = Log(Vec::new());
    let written_at = now - Duration::hours(11);
    let written = log.push_at(cp("- ship behind a flag"), written_at);
    let repeat = log.push_at(cp("- ship behind a flag\n"), now - Duration::minutes(8));

    let brief = Brief::from_events(c(), &log.0);
    assert_eq!(brief.decision_notes.len(), 1);
    assert_eq!(brief.decision_notes[0].seq, written);
    assert_eq!(brief.decision_notes[0].ts, written_at);
    // The checkpoint itself is still the latest one.
    assert_eq!(brief.checkpoints[0].seq, repeat);

    let changed = log.push_at(cp("- ship without the flag"), now);
    let brief = Brief::from_events(c(), &log.0);
    assert_eq!(brief.decision_notes[0].seq, changed);
}

#[test]
fn copied_blocks_leave_distinct_decisions_in_the_older_note() {
    let mut log = Log(Vec::new());
    let inherited = format!("- Release history {}", "x".repeat(DECISION_NOTE_CHARS));
    let unique = "- Keep the audit pending\n  - Verify the signed release";
    log.push(checkpoint_with_decisions(
        "senator::heading-only",
        "progress",
        "# Review postponed",
    ));
    log.push(checkpoint_with_decisions(
        "senator::earlier",
        "progress",
        &format!("# Decisions\n{inherited}\n\n{unique}"),
    ));
    log.push(checkpoint_with_decisions(
        "senator::later",
        "progress",
        &format!(
            "# Decisions\r\n{}  \r\n- Ship the release\r\n  - Verify the signed release",
            inherited.replace("Release history", "Release  history")
        ),
    ));

    let brief = Brief::from_events(c(), &log.0);
    assert_eq!(brief.decision_notes.len(), 3);
    assert!(brief.decision_notes[1].notes.ends_with(unique));
    assert!(!brief.decision_notes[1].notes.contains("Release history"));
    assert_eq!(brief.decision_notes[2].notes, "# Review postponed");
}

#[test]
fn explicitly_unseated_checkpoints_leave_the_brief_and_can_return_on_join() {
    use crate::committee_seat::{CommitteeSeatAction, CommitteeSeatChange};

    let mut log = Log(Vec::new());
    let former: SenatorName = "former".parse().unwrap();
    let change = |action| {
        CommitteeSeatChange {
            senator: former.clone(),
            action,
            by: "owner".parse().unwrap(),
        }
        .event(c(), EventId::new())
    };
    log.push(checkpoint_with_decisions(
        "senator::former",
        "Previous progress",
        "- Previous decision",
    ));
    log.push(checkpoint_with_decisions(
        "senator::current",
        "Current progress",
        "- Current decision",
    ));
    log.push(change(CommitteeSeatAction::Unseat));
    let mut builder = BriefBuilder::new(c());
    for event in &log.0 {
        builder.observe(event);
    }
    let brief = builder.brief();
    assert_eq!(brief.checkpoints.len(), 1);
    assert_eq!(brief.checkpoints[0].seq, Seq(2));
    assert_eq!(brief.decision_notes.len(), 1);
    assert_eq!(brief.decision_notes[0].seq, Seq(2));
    assert!(builder.latest_checkpoints().any(|c| c.agent == former));

    log.push(change(CommitteeSeatAction::Join));
    let brief = Brief::from_events(c(), &log.0);
    assert_eq!(brief.checkpoints.len(), 2);
    assert_eq!(brief.decision_notes.len(), 2);
}

#[test]
fn absent_agents_decision_notes_yield_to_active_agents() {
    let mut log = Log(Vec::new());
    let old_worker: SenatorName = "old-worker".parse().unwrap();
    let active_chair: SenatorName = "active-chair".parse().unwrap();
    log.push(checkpoint_with_decisions(
        "senator::old-worker",
        "v0.16 release",
        "- v0.16.0 released",
    ));
    log.push(presence_event(
        c(),
        &PresencePayload {
            dir: None,
            branch: None,
            hosted: Some(true),
            paused: false,
            agent: old_worker.clone(),
            state: PresenceState::Absent,
            since: Utc::now(),
            since_seq: Seq(1),
            previous: Some(PresenceState::Online),
            last_seen: None,
            cursor: None,
            lag: Some(0),
            new_owner: None,
        },
    ));
    // Sleeping committee (only absent seats): keeps the latest notes for cold return.
    let sleeping = Brief::from_events(c(), &log.0);
    assert_eq!(sleeping.decision_notes.len(), 1);
    assert_eq!(sleeping.decision_notes[0].agent, old_worker);

    // Once an active seat records decision notes, stale absent notes drop out.
    log.push(presence_event(
        c(),
        &PresencePayload {
            dir: None,
            branch: None,
            hosted: Some(true),
            paused: false,
            agent: active_chair.clone(),
            state: PresenceState::Online,
            since: Utc::now(),
            since_seq: Seq(2),
            previous: None,
            last_seen: None,
            cursor: None,
            lag: Some(0),
            new_owner: None,
        },
    ));
    log.push(checkpoint_with_decisions(
        "senator::active-chair",
        "v0.27 release",
        "- v0.27.0 active decisions",
    ));
    let awake = Brief::from_events(c(), &log.0);
    assert_eq!(awake.decision_notes.len(), 1);
    assert_eq!(awake.decision_notes[0].agent, active_chair);
    assert!(awake.decision_notes[0].notes.contains("v0.27.0"));
}

#[test]
fn round_trips_as_json_and_holds_no_words() {
    let now = Utc::now();
    let brief = Brief::from_events(c(), &full_log(now).0);
    let value = serde_json::to_value(&brief).unwrap();
    let back: Brief = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(back, brief);
    // The data names states and addresses; the words come at rendering.
    assert_eq!(value["presence"][0]["state"], "disconnected");
    assert_eq!(value["presence"][0]["agent"], "copilot");
    assert_eq!(value["checkpoints"][0]["agent"], "claude");
    assert_eq!(value["committee"], "refund-v2");
}
