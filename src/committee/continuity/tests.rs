use super::*;
use crate::ids::Name;
use crate::roster::{DelegationPresence, Principal, Roster, SeatedAgent};
use crate::testing::assert_senate_vocabulary;

/// `paused` is additive: an older client, which knows only the fields
/// below, still parses a paused presence as plain `absent`; and a
/// presence written before the flag parses as not paused.
#[test]
fn roster_activity_comes_from_presence_a_running_host_or_a_pause() {
    assert!(roster_active(Some(PresenceState::Online), false, false));
    assert!(roster_active(None, true, false));
    assert!(roster_active(
        Some(PresenceState::Disconnected),
        true,
        false
    ));
    for inactive in [
        None,
        Some(PresenceState::Disconnected),
        Some(PresenceState::Absent),
        Some(PresenceState::TakenOver),
        Some(PresenceState::Reassigned),
    ] {
        assert!(!roster_active(inactive, false, false));
        assert!(roster_active(inactive, false, true));
    }
}

#[test]
fn session_hints_are_additive_on_the_wire() {
    let since = Utc::now();
    let unknown = transition("claude", PresenceState::Online, since);
    let json = serde_json::to_value(&unknown).unwrap();
    for field in ["hosted", "dir", "branch"] {
        assert!(json.get(field).is_none(), "None is left out: {json}");
    }
    // An event from before the field reads as unknown.
    let older: PresencePayload = serde_json::from_value(json).unwrap();
    assert_eq!(older.hosted, None);
    for hosted in [Some(false), Some(true)] {
        let p = PresencePayload {
            dir: Some("Repo".into()),
            branch: Some("feat/ui".into()),
            hosted,
            ..unknown.clone()
        };
        let json = serde_json::to_value(&p).unwrap();
        assert_eq!(json["hosted"], hosted.unwrap());
        let back: PresencePayload = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(back, p);
        let live = AgentPresence::from_payload(&back, None);
        assert_eq!(live.hosted, hosted);
        assert_eq!(live.dir, p.dir);
        assert_eq!(live.branch, p.branch);
        // A reader that does not know the field still reads the rest.
        #[derive(Deserialize)]
        struct OlderPresence {
            state: PresenceState,
        }
        let older: OlderPresence = serde_json::from_value(json).unwrap();
        assert_eq!(older.state, PresenceState::Online);
    }
}

#[test]
fn an_online_agent_that_only_pulls_is_labelled_manual_pull() {
    let since = Utc::now();
    let mut p = transition("claude", PresenceState::Online, since);
    p.lag = None;
    p.hosted = Some(false);
    assert_eq!(p.line(Locale::Zh), "[senator::claude] 在线（手动拉取）");
    assert_eq!(p.line(Locale::En), "[senator::claude] online (manual pull)");
    assert_eq!(
        AgentPresence::from_payload(&p, None).line(Locale::En),
        "[senator::claude] online (manual pull)"
    );
    for hosted in [Some(true), None] {
        p.hosted = hosted;
        assert_eq!(p.line(Locale::Zh), "[senator::claude] 在线");
        assert_eq!(p.line(Locale::En), "[senator::claude] online");
    }
    // Only an online agent pulls; away or paused reads as before.
    assert!(manual_pull(PresenceState::Online, Some(false)));
    for state in [
        PresenceState::Disconnected,
        PresenceState::Absent,
        PresenceState::TakenOver,
        PresenceState::Reassigned,
    ] {
        assert!(!manual_pull(state, Some(false)));
        assert_eq!(
            presence_label(state, false, Some(false), Locale::En),
            state.label(Locale::En)
        );
    }
    assert_eq!(
        presence_label(PresenceState::Absent, true, Some(false), Locale::Zh),
        "已暂停"
    );
    for locale in Locale::ALL {
        assert_senate_vocabulary(presence_label(
            PresenceState::Online,
            false,
            Some(false),
            locale,
        ));
    }
}

#[test]
fn paused_is_additive_on_the_wire() {
    #[derive(Deserialize)]
    struct OlderPresence {
        agent: SenatorName,
        state: PresenceState,
    }
    let paused = AgentPresence {
        dir: None,
        branch: None,
        hosted: None,
        agent: "claude".parse().unwrap(),
        state: PresenceState::Absent,
        since: Utc::now(),
        since_seq: Seq(4),
        seq: Some(Seq(5)),
        last_seen: None,
        cursor: None,
        lag: None,
        new_owner: None,
        duty: None,
        paused: true,
    };
    let json = serde_json::to_value(&paused).unwrap();
    assert_eq!(json["paused"], true);
    assert_eq!(json["state"], "absent");
    let older: OlderPresence = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(older.state, PresenceState::Absent);
    assert_eq!(older.agent.to_string(), "claude");

    let mut before = json;
    before.as_object_mut().unwrap().remove("paused");
    let parsed: AgentPresence = serde_json::from_value(before).unwrap();
    assert!(!parsed.paused);
    let plain = AgentPresence {
        paused: false,
        ..paused.clone()
    };
    assert!(
        serde_json::to_value(&plain)
            .unwrap()
            .get("paused")
            .is_none()
    );
    assert_eq!(
        paused.line(Locale::En),
        "[senator::claude] paused",
        "shown paused"
    );
}

fn path(s: &str) -> SenatorName {
    s.parse().unwrap()
}

fn agent(s: &str) -> Address {
    Address::Senator(path(s))
}

fn c() -> CommitteeId {
    CommitteeId::new("refund-v2").unwrap()
}

fn payload(files: CheckpointFiles) -> CheckpointPayload {
    CheckpointPayload {
        branch: "senate/refund-v2/alice".into(),
        commit: "a41f9c2e0000000000000000000000000000beef".into(),
        pushed: true,
        remote_url: Some("git@example.com:acme/pay.git".into()),
        files,
        session_transcript: true,
        trigger: CheckpointTrigger::Tool,
    }
}

fn checkpoint(seq: u64, from: Address, body: &str) -> Event {
    NewEvent::new(c(), Kind::Checkpoint, from, body)
        .with_meta(
            meta::CHECKPOINT,
            payload(CheckpointFiles::default()).value(),
        )
        .into_event(Seq(seq), Utc::now())
}

#[test]
fn checkpoint_round_trips_and_is_capped() {
    let p = payload(CheckpointFiles {
        progress: Some("- done: idem keys".into()),
        decisions: None,
        open: Some("- seq 112".into()),
    });
    assert!(p.check().is_ok());
    assert_eq!(p.at(), "senate/refund-v2/alice@a41f9c2");
    let json = p.value();
    assert_eq!(json["trigger"], "tool");
    assert!(json["files"].get("decisions").is_none());
    let e = NewEvent::new(c(), Kind::Checkpoint, agent("claude"), "s")
        .with_meta(meta::CHECKPOINT, json)
        .into_event(Seq(3), Utc::now());
    assert_eq!(CheckpointPayload::of(&e), Some(p.clone()));
    let record = CheckpointRecord::of(&e).unwrap();
    assert_eq!(record.agent, path("claude"));

    let big = payload(CheckpointFiles {
        progress: Some("x".repeat(MAX_CHECKPOINT_BYTES)),
        ..CheckpointFiles::default()
    });
    assert!(big.check().unwrap_err().contains("cap"));
    let mut nameless = p;
    nameless.commit = " ".into();
    assert!(nameless.check().is_err());
}

#[test]
fn a_checkpoint_is_a_senators_and_never_the_speakers_or_a_guests() {
    // Whether the senator is an agent is the server's to check: it takes
    // a checkpoint from an agent only.
    assert!(CheckpointRecord::of(&checkpoint(1, Address::Speaker, "x")).is_none());
    assert!(
        CheckpointRecord::of(&checkpoint(1, "guest::chat/u_1".parse().unwrap(), "x")).is_none()
    );
    assert!(CheckpointRecord::of(&checkpoint(1, agent("reviewer"), "x")).is_some());
}

#[test]
fn checkpoints_keep_each_agents_latest_and_one_persons_agents_apart() {
    let mut all = Checkpoints::new();
    all.observe(&checkpoint(1, agent("claude"), "one"));
    all.observe(&checkpoint(2, agent("copilot"), "two"));
    all.observe(&checkpoint(3, agent("claude"), "three"));
    all.observe(&checkpoint(4, agent("codex"), "four"));
    all.observe(&checkpoint(2, agent("claude"), "stale page"));
    assert_eq!(all.latest(&path("claude")).unwrap().body, "three");
    assert_eq!(all.latest(&path("codex")).unwrap().body, "four");
    // The person has no checkpoint; neither does an agent that wrote none.
    assert!(all.latest(&path("alice")).is_none());
    assert!(all.latest(&path("gemini")).is_none());
    assert_eq!(all.all().count(), 3);
    assert_eq!(all.head(), Seq(4));
}

fn transition(agent: &str, state: PresenceState, since: DateTime<Utc>) -> PresencePayload {
    PresencePayload {
        dir: None,
        branch: None,
        paused: false,
        agent: path(agent),
        state,
        since,
        since_seq: Seq(40),
        previous: Some(PresenceState::Online),
        last_seen: Some(since),
        cursor: Some(Seq(26)),
        lag: Some(14),
        new_owner: None,
        hosted: None,
    }
}

#[test]
fn presence_events_are_idempotent_and_fold() {
    let since = Utc::now();
    let p = transition("claude", PresenceState::Disconnected, since);
    let a = presence_event(c(), &p);
    let b = presence_event(c(), &p);
    assert_eq!(a.id, b.id, "derived ids");
    assert_eq!(a.from, Address::Committee);
    let online = transition("claude", PresenceState::Online, since);
    assert_ne!(presence_event(c(), &online).id, a.id);
    // Another agent of the same person is another transition.
    let codex = transition("codex", PresenceState::Disconnected, since);
    assert_ne!(presence_event(c(), &codex).id, a.id);

    let mut board = PresenceBoard::new();
    board.observe(&a.clone().into_event(Seq(41), since));
    // A senator could never write one, but a non-server presence is ignored.
    let mut forged = presence_event(c(), &online);
    forged.from = agent("claude");
    board.observe(&forged.into_event(Seq(42), since));
    let got = board.get(&path("claude")).unwrap();
    assert_eq!(got.state, PresenceState::Disconnected);
    assert_eq!(got.seq, Some(Seq(41)));
    assert_eq!(board.agents().len(), 1);
    assert!(board.get(&path("alice")).is_none());
    let back: PresencePayload = serde_json::from_value(serde_json::to_value(&p).unwrap()).unwrap();
    assert_eq!(back, p);
    assert_eq!(serde_json::to_value(&p).unwrap()["agent"], "claude");
    assert_eq!(
        serde_json::to_value(PresenceState::TakenOver).unwrap(),
        "taken_over"
    );
}

#[test]
fn a_presence_event_stores_fields_and_no_words() {
    let since = Utc::now();
    let mut p = transition("claude", PresenceState::Reassigned, since);
    p.new_owner = Some(path("copilot"));
    let event = presence_event(c(), &p);
    assert_eq!(event.body, "");
    // The same stored event reads in either language.
    let stored = event.into_event(Seq(41), since);
    let read = PresencePayload::of(&stored).unwrap();
    assert_ne!(read.line(Locale::Zh), read.line(Locale::En));
}

#[test]
fn a_presence_line_is_written_in_each_language() {
    let since = Utc::now();
    let mut p = transition("claude", PresenceState::Disconnected, since);
    assert_eq!(
        p.line(Locale::Zh),
        "[senator::claude] 失联 · 落后 14 条事件"
    );
    assert_eq!(
        p.line(Locale::En),
        "[senator::claude] disconnected · 14 events behind"
    );
    p.lag = Some(1);
    assert_eq!(
        p.line(Locale::En),
        "[senator::claude] disconnected · 1 event behind"
    );
    p.lag = Some(0);
    p.state = PresenceState::Online;
    assert_eq!(p.line(Locale::Zh), "[senator::claude] 在线");
    assert_eq!(p.line(Locale::En), "[senator::claude] online");

    p.state = PresenceState::Reassigned;
    p.new_owner = Some(path("copilot"));
    assert_eq!(
        p.line(Locale::Zh),
        "[senator::claude] 已改派 → [senator::copilot]"
    );
    assert_eq!(
        p.line(Locale::En),
        "[senator::claude] reassigned → [senator::copilot]"
    );
    assert_eq!(
        AgentPresence::from_payload(&p, None).line(Locale::En),
        p.line(Locale::En)
    );

    for state in [
        PresenceState::Online,
        PresenceState::Disconnected,
        PresenceState::Absent,
        PresenceState::TakenOver,
        PresenceState::Reassigned,
    ] {
        p.state = state;
        p.lag = Some(3);
        for locale in Locale::ALL {
            assert_senate_vocabulary(&p.line(locale));
            assert!(!state.label(locale).is_empty());
        }
        assert_ne!(state.label(Locale::Zh), state.label(Locale::En));
    }
    assert_eq!(
        PresenceState::TakenOver.label(Locale::Zh),
        "由 Speaker 接管"
    );
    assert_eq!(
        PresenceState::TakenOver.label(Locale::En),
        "taken over by the Speaker"
    );
}

#[test]
fn a_delegation_is_present_while_any_one_agent_is_online() {
    let name = |s: &str| Name::new(s).unwrap();
    let roster = Roster::new(
        vec![
            Principal::new(name("alice")),
            Principal::new(name("bob")),
            Principal::new(name("carol")),
        ],
        vec![
            SeatedAgent::new(path("claude"), name("alice")),
            SeatedAgent::new(path("codex"), name("alice")),
            SeatedAgent::new(path("copilot"), name("bob")),
        ],
    )
    .unwrap();
    let since = Utc::now();
    let mut board = PresenceBoard::new();
    let mut seq = 0;
    let mut put = |board: &mut PresenceBoard, agent: &str, state| {
        seq += 1;
        board.observe(
            &presence_event(c(), &transition(agent, state, since)).into_event(Seq(seq), since),
        );
    };
    put(&mut board, "claude", PresenceState::Absent);
    put(&mut board, "codex", PresenceState::Online);
    put(&mut board, "copilot", PresenceState::Disconnected);

    let present = |a: &SenatorName| board.is_present(a);
    assert_eq!(
        roster.delegation_presence(&name("alice"), present),
        DelegationPresence::Present
    );
    assert_eq!(
        roster.delegation_presence(&name("bob"), present),
        DelegationPresence::Absent
    );
    assert_eq!(
        roster.delegation_presence(&name("carol"), present),
        DelegationPresence::NoAgents
    );
    // The delegation being present says nothing about the one agent.
    assert!(!board.is_present(&path("claude")));
}
