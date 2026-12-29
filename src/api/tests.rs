use super::*;
use crate::roster::{Principal, Roster, SeatedAgent};
use serde_json::json;

fn c() -> CommitteeId {
    CommitteeId::new("refund-v2").unwrap()
}

fn path(s: &str) -> SenatorName {
    s.parse().unwrap()
}

#[test]
fn a_child_seat_alias_is_additive_on_the_wire() {
    let old = json!({"committee": "refund-v2", "senator": "claude-1", "presence": "online"});
    let seat: ChildSeat = serde_json::from_value(old.clone()).unwrap();
    assert!(!seat.paused);
    assert_eq!(seat.alias, None, "a child from before aliases sends none");
    assert_eq!(
        serde_json::to_value(&seat).unwrap(),
        old,
        "none is not sent"
    );
    let aliased = ChildSeat {
        dir: Some("Repo".into()),
        branch: Some("feat/ui".into()),
        alias: Some(path("refund-dev")),
        presence: PresenceState::Absent,
        paused: true,
        ..seat
    };
    let wire = serde_json::to_value(&aliased).unwrap();
    assert_eq!(wire["paused"], true);
    assert_eq!(wire["alias"], "refund-dev");
    assert_eq!(serde_json::from_value::<ChildSeat>(wire).unwrap(), aliased);
}

#[test]
fn everything_done_as_an_agent_names_the_agent() {
    let hb: Heartbeat = serde_json::from_value(json!({
        "agent": "claude", "sessions": 2, "cursor": 40
    }))
    .unwrap();
    assert_eq!(hb.agent, path("claude"));
    // A heartbeat with no agent is nobody's; an owner-prefixed one is
    // not a name.
    assert!(serde_json::from_value::<Heartbeat>(json!({ "sessions": 2, "cursor": 40 })).is_err());
    assert!(
        serde_json::from_value::<Heartbeat>(json!({
            "agent": "wendell/claude", "sessions": 2, "cursor": 40
        }))
        .is_err()
    );

    let stream: StreamQuery =
        serde_json::from_value(json!({ "after": 7, "senator": "codex" })).unwrap();
    assert_eq!(stream.senator, Some(path("codex")));
    // A person reading, with no agent behind the stream.
    let reading: StreamQuery = serde_json::from_value(json!({})).unwrap();
    assert_eq!((reading.after, reading.senator), (Seq::ZERO, None));

    let cursor: CursorQuery = serde_json::from_value(json!({ "senator": "claude" })).unwrap();
    assert_eq!(cursor.senator, Some(path("claude")));
    let whose: CheckpointQuery = serde_json::from_value(json!({ "agent": "claude" })).unwrap();
    assert_eq!(whose.agent, path("claude"));
    assert!(serde_json::from_value::<CheckpointQuery>(json!({})).is_err());
}

#[test]
fn me_names_the_senate_and_the_persons_agents() {
    let old: Me = serde_json::from_value(json!({ "person": "wendell" })).unwrap();
    assert_eq!(old.senate.as_str(), "senate", "an older server is `senate`");
    assert_eq!(old.parent, None);
    assert!(old.agents.is_empty() && old.committees.is_empty());
    assert_eq!(old.epoch, "");
    assert_eq!(old.speaker, None, "an older server names no Speaker");
    assert!(old.person_names.is_empty(), "an older server names no one");
    assert!(
        old.triaged,
        "a server that does not say judges, as all once did"
    );
    assert_eq!(
        old.seat_duty_policy,
        crate::SeatDutyPolicy::Off,
        "a server that does not say asks no seat for a duty"
    );
    // An older server's `presider` is ignored.
    assert!(
        serde_json::from_value::<Me>(json!({ "person": "wendell", "presider": "x/y" })).is_ok()
    );

    let me = Me {
        managed_senators: vec![],
        person: Name::new("wendell").unwrap(),
        person_kind: crate::roster::PrincipalKind::Person,
        senate: Name::new("north-desk").unwrap(),
        parent: Some("acme".parse().unwrap()),
        people: People::new([Name::new("wendell").unwrap()]),
        person_names: PersonNames::new([(Name::new("wendell").unwrap(), "魏德宏".into())]),
        speaker: Some(SpeakerSeat::Senator(path("claude"))),
        office: None,
        children: Vec::new(),
        agents: vec![path("claude"), path("codex")],
        committees: vec![c()],
        archived: Vec::new(),
        private: Vec::new(),
        epoch: "e1".into(),
        triaged: false,
        version: Some("0.4.0".into()),
        seat_duty_policy: crate::SeatDutyPolicy::Off,
        appointed_authority: false,
        command_chain: false,
        in_person_actions: Default::default(),
    };
    let value = serde_json::to_value(&me).unwrap();
    assert!(
        value.get("seat_duty_policy").is_none(),
        "off is not written: an older reader sees what it always saw"
    );
    let asking = Me {
        seat_duty_policy: crate::SeatDutyPolicy::Require,
        ..me.clone()
    };
    let told = serde_json::to_value(&asking).unwrap();
    assert_eq!(told["seat_duty_policy"], "require");
    assert_eq!(serde_json::from_value::<Me>(told).unwrap(), asking);
    assert_eq!(value["senate"], "north-desk");
    assert_eq!(value["parent"], "acme", "as configured");
    assert_eq!(value["people"], json!(["wendell"]));
    assert_eq!(value["person_names"], json!({ "wendell": "魏德宏" }));
    assert_eq!(value["speaker"], json!({ "senator": "claude" }));
    assert_eq!(value["triaged"], false);
    assert_eq!(value["version"], "0.4.0");
    assert_eq!(me.senate_path().to_string(), "/acme/north-desk");
    assert_eq!(old.senate_path().to_string(), "/senate");
    assert_eq!(serde_json::from_value::<Me>(value).unwrap(), me);
}

#[test]
fn an_ambiguous_recipient_is_refused_with_the_candidates() {
    let name = |s: &str| Name::new(s).unwrap();
    let roster = Roster::new(
        vec![Principal::new(name("wendell"))],
        vec![
            SeatedAgent::new(path("claude"), name("wendell")),
            SeatedAgent::new(path("codex"), name("wendell")),
        ],
    )
    .unwrap();
    let to = ["senator::*".parse().unwrap()];
    let refused = ApiError::from(&roster.resolve_recipients(&to).unwrap_err());
    assert_eq!(refused.code, code::AMBIGUOUS_RECIPIENT);
    assert_eq!(refused.candidates, [path("claude"), path("codex")]);
    let value = serde_json::to_value(&refused).unwrap();
    assert_eq!(value["candidates"], json!(["claude", "codex"]));
    assert_eq!(serde_json::from_value::<ApiError>(value).unwrap(), refused);

    let refused = ApiError::from(&ResolveError::NoAgent);
    assert_eq!(refused.code, code::BAD_REQUEST);
    // Other errors carry no candidates, on the wire or off it.
    let plain = ApiError::new(code::FORBIDDEN, "no");
    assert_eq!(
        serde_json::to_value(&plain).unwrap(),
        json!({ "code": "forbidden", "message": "no" })
    );
}

#[test]
fn a_resolution_says_here_elsewhere_or_which() {
    let q: ResolveQuery = serde_json::from_value(
        json!({ "name": "ledger::senator::codex", "committee": "refund-v2" }),
    )
    .unwrap();
    assert_eq!(q.name.to_string(), "ledger::senator::codex");
    assert_eq!(q.committee, Some(c()));
    let here = Resolved::Here {
        locator: "acme::ledger::senator::codex".parse().unwrap(),
        committee: CommitteeId::new("ledger").unwrap(),
        address: "senator::codex".parse().unwrap(),
    };
    let value = serde_json::to_value(&here).unwrap();
    assert_eq!(value["found"], "here");
    assert_eq!(value["locator"], "acme::ledger::senator::codex");
    assert_eq!(serde_json::from_value::<Resolved>(value).unwrap(), here);
    assert_eq!(
        serde_json::to_value(Resolved::Elsewhere).unwrap(),
        json!({ "found": "elsewhere" })
    );
}

#[test]
fn threads_can_be_asked_for_one_agent() {
    let q: ThreadsQuery =
        serde_json::from_value(json!({ "state": "suspended", "agent": "codex" })).unwrap();
    assert_eq!(q.state, Some(StatusState::Suspended));
    assert_eq!(q.agent, Some(path("codex")));
    assert_eq!(
        serde_json::to_value(ThreadsQuery::default()).unwrap(),
        json!({})
    );
}
